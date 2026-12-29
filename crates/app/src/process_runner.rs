//! The single audited place where `crates/app` starts processes (ADR-06).
//!
//! Every child gets no standard input, piped and bounded output, and its own
//! process group on Unix, so stopping it also stops what it spawned.

use std::ffi::OsString;
use std::fmt;
use std::io::{self, BufRead, BufReader, Read};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use tokio::sync::mpsc;

const MAX_LINE_BYTES: usize = 8 * 1024;
const STDERR_TAIL_BYTES: usize = 8 * 1024;
const LINE_CHANNEL_CAPACITY: usize = 64;
const EXIT_POLL: Duration = Duration::from_millis(20);

/// A long-lived server process to start.
pub(crate) struct ServerCommand {
    pub(crate) program: PathBuf,
    pub(crate) args: Vec<OsString>,
    /// Variables set on top of the inherited environment.
    pub(crate) env: Vec<(OsString, OsString)>,
    /// Inherited variables removed from the child environment.
    pub(crate) env_remove: Vec<OsString>,
    pub(crate) current_dir: Option<PathBuf>,
}

impl fmt::Debug for ServerCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerCommand")
            .field("program", &self.program)
            .field("args", &self.args)
            .finish_non_exhaustive()
    }
}

/// A running child, stopped with its process group when dropped.
pub(crate) struct ServerProcess {
    child: Child,
    stdout: mpsc::Receiver<String>,
    stderr_tail: Arc<Mutex<Vec<u8>>>,
    stopped: bool,
}

impl ServerProcess {
    pub(crate) fn spawn(command: &ServerCommand) -> io::Result<Self> {
        #[expect(
            clippy::disallowed_methods,
            reason = "the audited process seam every spawn goes through"
        )]
        let mut process = Command::new(&command.program);
        process
            .args(&command.args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for name in &command.env_remove {
            process.env_remove(name);
        }
        process.envs(command.env.iter().map(|(name, value)| (name, value)));
        if let Some(directory) = &command.current_dir {
            process.current_dir(directory);
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt as _;
            process.process_group(0);
        }
        let mut child = process.spawn()?;
        let (lines, stdout) = mpsc::channel(LINE_CHANNEL_CAPACITY);
        let stderr_tail = Arc::new(Mutex::new(Vec::new()));
        let output = child.stdout.take();
        let errors = child.stderr.take();
        let running = Self {
            child,
            stdout,
            stderr_tail: Arc::clone(&stderr_tail),
            stopped: false,
        };
        if let Some(output) = output {
            thread::Builder::new()
                .name("server-stdout".to_owned())
                .spawn(move || {
                    pump_lines(output, |line| {
                        let _ = lines.try_send(String::from_utf8_lossy(line).into_owned());
                    });
                })?;
        }
        if let Some(errors) = errors {
            thread::Builder::new()
                .name("server-stderr".to_owned())
                .spawn(move || {
                    pump_lines(errors, |line| {
                        let mut tail = stderr_tail.lock().unwrap_or_else(PoisonError::into_inner);
                        tail.extend_from_slice(line);
                        let excess = tail.len().saturating_sub(STDERR_TAIL_BYTES);
                        tail.drain(..excess);
                    });
                })?;
        }
        Ok(running)
    }

    /// The next line of standard output, or `None` once it closes.
    pub(crate) async fn next_line(&mut self) -> Option<String> {
        self.stdout.recv().await
    }

    /// The most recent standard error output.
    pub(crate) fn stderr_tail(&self) -> String {
        let tail = self
            .stderr_tail
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        String::from_utf8_lossy(&tail).trim().to_owned()
    }

    pub(crate) fn is_running(&mut self) -> bool {
        !self.stopped && matches!(self.child.try_wait(), Ok(None))
    }

    /// Asks the process group to exit, then kills whatever remains after `grace`.
    pub(crate) async fn terminate(&mut self, grace: Duration) {
        if self.stopped {
            return;
        }
        #[cfg(unix)]
        signal_group(&self.child, rustix::process::Signal::TERM);
        let deadline = tokio::time::Instant::now() + grace;
        while self.is_running() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(EXIT_POLL).await;
        }
        self.kill();
    }

    fn kill(&mut self) {
        if std::mem::replace(&mut self.stopped, true) {
            return;
        }
        #[cfg(unix)]
        signal_group(&self.child, rustix::process::Signal::KILL);
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        self.kill();
    }
}

#[cfg(unix)]
fn signal_group(child: &Child, signal: rustix::process::Signal) {
    let _ = rustix::process::kill_process_group(rustix::process::Pid::from_child(child), signal);
}

/// Reads `source` line by line until it closes, truncating overlong lines.
fn pump_lines(source: impl Read, mut on_line: impl FnMut(&[u8])) {
    let mut reader = BufReader::new(source);
    let mut line = Vec::new();
    loop {
        let chunk = match reader.fill_buf() {
            Ok(chunk) if !chunk.is_empty() => chunk,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            _ => break,
        };
        let (length, complete) = chunk
            .iter()
            .position(|&byte| byte == b'\n')
            .map_or((chunk.len(), false), |end| (end + 1, true));
        let room = MAX_LINE_BYTES.saturating_sub(line.len());
        line.extend_from_slice(chunk.get(..length.min(room)).unwrap_or_default());
        reader.consume(length);
        if complete {
            on_line(&line);
            line.clear();
        }
    }
    if !line.is_empty() {
        on_line(&line);
    }
}
