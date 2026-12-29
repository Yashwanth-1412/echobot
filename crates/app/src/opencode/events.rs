//! The shared `GET /api/event` stream of one server, routed to per-session
//! subscribers and reconnected when it drops or goes silent.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::task::AbortHandle;

use super::OpenCodeError;
use super::client::OpenCodeClient;

const SUBSCRIBER_CAPACITY: usize = 4096;
const MAX_FRAME_BYTES: usize = 16 << 20;
const ATTEMPTS_BEFORE_LOSS: u32 = 5;
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(10);
const FIRST_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

pub(crate) enum StreamMessage {
    Event(Arc<Value>),
    /// Events may have been missed while the stream reconnected.
    Reconnected,
    /// No more events will arrive on this subscription.
    Lost(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Link {
    Connecting,
    Open,
    Failed(OpenCodeError),
}

struct Subscriber {
    session_id: String,
    sender: mpsc::Sender<StreamMessage>,
}

struct Shared {
    subscribers: Mutex<Vec<Subscriber>>,
    link: watch::Sender<Link>,
}

impl Shared {
    fn subscribers(&self) -> MutexGuard<'_, Vec<Subscriber>> {
        self.subscribers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Delivers a session's event, dropping a subscriber that fell behind so it
    /// sees the channel close instead of silently missing events.
    fn route(&self, event: Value) {
        let Some(session_id) = event
            .get("data")
            .and_then(|data| {
                data.get("sessionID")
                    .or_else(|| data.get("form").and_then(|form| form.get("sessionID")))
            })
            .and_then(Value::as_str)
            .map(str::to_owned)
        else {
            return;
        };
        let event = Arc::new(event);
        self.subscribers().retain(|subscriber| {
            if subscriber.session_id != session_id {
                return !subscriber.sender.is_closed();
            }
            subscriber
                .sender
                .try_send(StreamMessage::Event(Arc::clone(&event)))
                .is_ok()
        });
    }

    fn announce_reconnect(&self) {
        self.subscribers().retain(|subscriber| {
            subscriber
                .sender
                .try_send(StreamMessage::Reconnected)
                .is_ok()
        });
    }

    fn lose(&self, error: &OpenCodeError) {
        for subscriber in self.subscribers().drain(..) {
            let _ = subscriber
                .sender
                .try_send(StreamMessage::Lost(error.to_string()));
        }
        self.link.send_replace(Link::Failed(error.clone()));
    }
}

pub(crate) struct EventStream {
    shared: Arc<Shared>,
    reader: AbortHandle,
}

impl EventStream {
    /// Starts reading the stream on the current Tokio runtime.
    pub(crate) fn start(client: Arc<OpenCodeClient>, idle_timeout: Duration) -> Self {
        let shared = Arc::new(Shared {
            subscribers: Mutex::new(Vec::new()),
            link: watch::Sender::new(Link::Connecting),
        });
        let reader = tokio::spawn(read(client, Arc::clone(&shared), idle_timeout)).abort_handle();
        Self { shared, reader }
    }

    /// Receives events for one session, once the stream is connected.
    pub(crate) async fn subscribe(
        &self,
        session_id: &str,
    ) -> Result<mpsc::Receiver<StreamMessage>, OpenCodeError> {
        let (sender, receiver) = mpsc::channel(SUBSCRIBER_CAPACITY);
        self.shared.subscribers().push(Subscriber {
            session_id: session_id.to_owned(),
            sender,
        });
        let mut link = self.shared.link.subscribe();
        let ready = tokio::time::timeout(
            SUBSCRIBE_TIMEOUT,
            link.wait_for(|link| {
                *link == Link::Open || *link == Link::Failed(OpenCodeError::Unauthorized)
            }),
        )
        .await
        .map(|state| state.map(|state| state.clone()));
        match ready {
            Ok(Ok(Link::Open)) => Ok(receiver),
            Ok(Ok(Link::Failed(error))) => Err(error),
            _ => match self.shared.link.borrow().clone() {
                Link::Failed(error) => Err(error),
                _ => Err(OpenCodeError::Transport("event stream did not connect")),
            },
        }
    }
}

impl Drop for EventStream {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

async fn read(client: Arc<OpenCodeClient>, shared: Arc<Shared>, idle_timeout: Duration) {
    let mut failures = 0_u32;
    let mut connected_before = false;
    loop {
        let error = match client.events().await {
            Ok(response) => {
                let mut decoder = SseDecoder::default();
                let mut stream = response.bytes_stream();
                let mut open = false;
                while let Ok(Some(Ok(chunk))) =
                    tokio::time::timeout(idle_timeout, stream.next()).await
                {
                    let Some(frames) = decoder.push(&chunk) else {
                        break;
                    };
                    for frame in frames {
                        if !open {
                            open = true;
                            failures = 0;
                            if std::mem::replace(&mut connected_before, true) {
                                shared.announce_reconnect();
                            }
                            shared.link.send_replace(Link::Open);
                        }
                        if let Ok(event) = serde_json::from_str(&frame) {
                            shared.route(event);
                        }
                    }
                }
                OpenCodeError::Transport("event stream closed")
            }
            Err(OpenCodeError::Unauthorized) => {
                shared.lose(&OpenCodeError::Unauthorized);
                return;
            }
            Err(error) => error,
        };
        shared.link.send_if_modified(|link| {
            let was_open = *link == Link::Open;
            if was_open {
                *link = Link::Connecting;
            }
            was_open
        });
        failures = failures.saturating_add(1);
        if failures >= ATTEMPTS_BEFORE_LOSS {
            shared.lose(&error);
        }
        let backoff = FIRST_BACKOFF.saturating_mul(1 << failures.min(10));
        tokio::time::sleep(backoff.min(MAX_BACKOFF)).await;
    }
}

/// Splits a byte stream into the `data` payload of each server-sent event.
#[derive(Default)]
struct SseDecoder {
    line: Vec<u8>,
    data: Option<Vec<u8>>,
}

impl SseDecoder {
    /// Returns the frames completed by `chunk`, or `None` once a frame exceeds
    /// the size limit.
    fn push(&mut self, chunk: &[u8]) -> Option<Vec<String>> {
        let mut frames = Vec::new();
        for piece in chunk.split_inclusive(|&byte| byte == b'\n') {
            self.line.extend_from_slice(piece);
            let buffered = self.data.as_ref().map_or(0, Vec::len);
            if self.line.len().saturating_add(buffered) > MAX_FRAME_BYTES {
                return None;
            }
            if !piece.ends_with(b"\n") {
                break;
            }
            let line = std::mem::take(&mut self.line);
            let line = line.strip_suffix(b"\n").unwrap_or(&line);
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if line.is_empty() {
                if let Some(data) = self.data.take() {
                    frames.push(String::from_utf8_lossy(&data).into_owned());
                }
            } else if let Some(value) = line.strip_prefix(b"data:") {
                let value = value.strip_prefix(b" ").unwrap_or(value);
                match &mut self.data {
                    Some(data) => {
                        data.push(b'\n');
                        data.extend_from_slice(value);
                    }
                    None => self.data = Some(value.to_vec()),
                }
            }
        }
        Some(frames)
    }
}
