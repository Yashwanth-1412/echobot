//! Monotonic per-thread sequence assignment, idempotent event deduplication,
//! and snapshot+cursor replay filtering.

use serde::{Deserialize, Serialize};
use std::error::Error;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;

/// Strictly monotonic per-thread event sequence number.
///
/// `Seq::ZERO` represents the empty state before any event has been assigned.
/// Real events start at `Seq::FIRST` (`1`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Seq(u64);

impl Seq {
    /// Empty sequence position prior to the first event.
    pub const ZERO: Self = Self(0);
    /// First valid event sequence number.
    pub const FIRST: Self = Self(1);
    /// Maximum representable sequence number.
    pub const MAX: Self = Self(u64::MAX);

    /// Wraps a raw `u64` sequence number.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the underlying `u64` value.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Returns `true` if no events have been observed (`Seq(0)`).
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// Returns the strictly next sequence number, failing closed on `u64::MAX`.
    pub const fn next(self) -> Result<Self, SeqError> {
        match self.0.checked_add(1) {
            Some(next) => Ok(Self(next)),
            None => Err(SeqError::Overflow),
        }
    }
}

impl fmt::Display for Seq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<u64> for Seq {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<Seq> for u64 {
    fn from(seq: Seq) -> Self {
        seq.0
    }
}

/// Client acknowledgment cursor representing the last `Seq` already applied.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Cursor(Seq);

impl Cursor {
    /// Initial cursor before any event has been received.
    pub const ZERO: Self = Self(Seq::ZERO);

    /// Creates a cursor at `last_seq`.
    #[must_use]
    pub const fn new(last_seq: Seq) -> Self {
        Self(last_seq)
    }

    /// Returns the last acknowledged `Seq`.
    #[must_use]
    pub const fn last_seq(self) -> Seq {
        self.0
    }

    /// Returns the raw `u64` sequence position.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0.as_u64()
    }

    /// Computes `max(snapshot_seq, self.last_seq)` as the exclusive replay floor.
    #[must_use]
    pub const fn effective_floor(self, snapshot_seq: Seq) -> Seq {
        if self.0.as_u64() >= snapshot_seq.as_u64() {
            self.0
        } else {
            snapshot_seq
        }
    }
}

impl From<Seq> for Cursor {
    fn from(seq: Seq) -> Self {
        Self(seq)
    }
}

/// Errors produced by sequence arithmetic, snapshot compaction, or replay checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum SeqError {
    /// Advancing `Seq` would overflow `u64::MAX`.
    Overflow,
    /// Snapshot sequence fell outside `[current_snapshot, last_seq]`.
    InvalidSnapshotSeq {
        /// Current compacted snapshot sequence.
        current_snapshot: Seq,
        /// Requested new snapshot sequence.
        requested: Seq,
        /// Latest assigned sequence in the log.
        last_seq: Seq,
    },
    /// Replay input was not strictly ascending.
    NonMonotonicSeq {
        /// Sequence number that the incoming event needed to exceed.
        expected_after: Seq,
        /// Out-of-order or repeated sequence number encountered.
        actual: Seq,
    },
    /// Replay input skipped one or more sequence numbers.
    SeqGap {
        /// Next contiguous sequence number expected.
        expected: Seq,
        /// Actual sequence number encountered.
        actual: Seq,
    },
    /// Replay input contained two distinct entries sharing an `EventId`.
    DuplicateEventId {
        /// Sequence number where the event ID first appeared.
        existing_seq: Seq,
        /// Later sequence number carrying the duplicate event ID.
        duplicate_seq: Seq,
    },
    /// Bounded log reached its configured entry limit.
    CapacityExceeded {
        /// Maximum retained entries allowed.
        capacity: usize,
    },
}

impl fmt::Display for SeqError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Overflow => write!(f, "sequence number overflow at u64::MAX"),
            Self::InvalidSnapshotSeq {
                current_snapshot,
                requested,
                last_seq,
            } => write!(
                f,
                "invalid snapshot seq {requested}: expected within [{current_snapshot}, {last_seq}]"
            ),
            Self::NonMonotonicSeq {
                expected_after,
                actual,
            } => write!(
                f,
                "non-monotonic sequence {actual}: expected > {expected_after}"
            ),
            Self::SeqGap { expected, actual } => {
                write!(f, "sequence gap: expected {expected}, got {actual}")
            }
            Self::DuplicateEventId {
                existing_seq,
                duplicate_seq,
            } => write!(
                f,
                "duplicate event id at seq {duplicate_seq} (already assigned seq {existing_seq})"
            ),
            Self::CapacityExceeded { capacity } => {
                write!(f, "sequence log capacity exceeded ({capacity})")
            }
        }
    }
}

impl Error for SeqError {}

/// One sequenced, deduplicable event entry stored in a `SeqLog`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeqEntry<K, T> {
    /// Assigned strictly monotonic sequence number.
    pub seq: Seq,
    /// Idempotency key for deduplication.
    pub event_id: K,
    /// Event payload.
    pub payload: T,
}

/// Result of attempting to append an event to a `SeqLog`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "outcome")]
pub enum AppendOutcome {
    /// New event accepted and assigned `seq`.
    Appended {
        /// Newly assigned strictly monotonic sequence number.
        seq: Seq,
    },
    /// Duplicate `event_id` ignored without advancing `next_seq`.
    Duplicate {
        /// Existing sequence number originally assigned to this `event_id`.
        existing_seq: Seq,
    },
}

impl AppendOutcome {
    /// Returns the sequence number associated with the event.
    #[must_use]
    pub const fn seq(self) -> Seq {
        match self {
            Self::Appended { seq } => seq,
            Self::Duplicate { existing_seq } => existing_seq,
        }
    }

    /// Returns `true` if this submission was deduplicated as an existing event.
    #[must_use]
    pub const fn is_duplicate(self) -> bool {
        matches!(self, Self::Duplicate { .. })
    }
}

struct Djb2XorHasher(u64);

impl Djb2XorHasher {
    const OFFSET_BASIS: u64 = 5381;

    const fn new() -> Self {
        Self(Self::OFFSET_BASIS)
    }
}

impl Hasher for Djb2XorHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self.0.wrapping_shl(5).wrapping_add(self.0) ^ u64::from(byte);
        }
    }
}

fn deterministic_hash<K: Hash>(key: &K) -> u64 {
    let mut hasher = Djb2XorHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

fn bucket_len_for(min_entries: usize) -> usize {
    if min_entries == 0 {
        return 0;
    }
    let doubled = min_entries.saturating_mul(2).max(4);
    doubled.checked_next_power_of_two().unwrap_or(doubled)
}

fn encode_bucket_index(idx: usize) -> Option<NonZeroUsize> {
    idx.checked_add(1).and_then(NonZeroUsize::new)
}

fn decode_bucket_index(slot: NonZeroUsize) -> usize {
    slot.get() - 1
}

fn probe_slice<K: Eq + Hash>(
    entries: &[(K, Seq)],
    buckets: &[Option<NonZeroUsize>],
    event_id: &K,
    hash: u64,
) -> Option<Seq> {
    let len = buckets.len();
    if len == 0 {
        return None;
    }
    let mask = len - 1;
    let mut slot = (hash as usize) & mask;
    for _ in 0..len {
        let encoded = buckets.get(slot).copied().flatten()?;
        let idx = decode_bucket_index(encoded);
        if let Some((seen_id, seq)) = entries.get(idx)
            && seen_id == event_id
        {
            return Some(*seq);
        }
        slot = (slot + 1) & mask;
    }
    None
}

/// Deterministic event-ID deduplication index backing a `SeqLog`.
pub trait EventIdIndex<K> {
    /// Returns the number of tracked deduplication keys.
    fn len(&self) -> usize;

    /// Returns `true` if no deduplication keys have been recorded.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Looks up the assigned `Seq` for `event_id`.
    fn lookup(&self, event_id: &K) -> Option<Seq>;

    /// Inserts `(event_id, seq)` into the index.
    fn insert(&mut self, event_id: K, seq: Seq) -> Result<(), SeqError>;
}

/// Dynamically growing deterministic open-addressing index for `EventId` deduplication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashSeenIndex<K> {
    entries: Vec<(K, Seq)>,
    buckets: Vec<Option<NonZeroUsize>>,
}

impl<K> Default for HashSeenIndex<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K> HashSeenIndex<K> {
    /// Creates an empty index with no initial allocation.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            entries: Vec::new(),
            buckets: Vec::new(),
        }
    }

    /// Creates an empty index pre-allocated for `capacity` distinct event IDs.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        let bucket_len = bucket_len_for(capacity);
        Self {
            entries: Vec::with_capacity(capacity),
            buckets: vec![None; bucket_len],
        }
    }
}

impl<K: Eq + Hash> HashSeenIndex<K> {
    fn rehash(&mut self, new_len: usize) {
        let mut next_buckets = vec![None; new_len];
        for (idx, (key, _)) in self.entries.iter().enumerate() {
            let hash = deterministic_hash(key);
            insert_bucket_slot(&mut next_buckets, hash, idx);
        }
        self.buckets = next_buckets;
    }
}

impl<K: Eq + Hash> EventIdIndex<K> for HashSeenIndex<K> {
    fn len(&self) -> usize {
        self.entries.len()
    }

    fn lookup(&self, event_id: &K) -> Option<Seq> {
        if self.entries.is_empty() {
            return None;
        }
        let hash = deterministic_hash(event_id);
        probe_slice(&self.entries, &self.buckets, event_id, hash)
    }

    fn insert(&mut self, event_id: K, seq: Seq) -> Result<(), SeqError> {
        let idx = self.entries.len();
        let needs_grow = idx >= (self.buckets.len() >> 1);
        let hash = deterministic_hash(&event_id);
        self.entries.push((event_id, seq));
        if needs_grow {
            let new_len = if self.buckets.is_empty() {
                4
            } else {
                self.buckets.len().saturating_mul(2)
            };
            self.rehash(new_len);
        } else {
            insert_bucket_slot(&mut self.buckets, hash, idx);
        }
        Ok(())
    }
}

/// Fixed-capacity deterministic open-addressing index using the same hash and
/// linear-probing logic as `HashSeenIndex` without dynamic rehashing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixedHashSeenIndex<K, const BUCKETS: usize> {
    entries: Vec<(K, Seq)>,
    buckets: [Option<NonZeroUsize>; BUCKETS],
}

impl<K, const BUCKETS: usize> FixedHashSeenIndex<K, BUCKETS> {
    /// Creates an empty fixed-bucket index pre-allocated for `BUCKETS / 2` entries.
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: Vec::with_capacity(BUCKETS / 2),
            buckets: [None; BUCKETS],
        }
    }
}

impl<K, const BUCKETS: usize> Default for FixedHashSeenIndex<K, BUCKETS> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + Hash, const BUCKETS: usize> EventIdIndex<K> for FixedHashSeenIndex<K, BUCKETS> {
    fn len(&self) -> usize {
        self.entries.len()
    }

    fn lookup(&self, event_id: &K) -> Option<Seq> {
        if self.entries.is_empty() {
            return None;
        }
        let hash = deterministic_hash(event_id);
        probe_slice(&self.entries, &self.buckets, event_id, hash)
    }

    fn insert(&mut self, event_id: K, seq: Seq) -> Result<(), SeqError> {
        let capacity = BUCKETS / 2;
        if self.entries.len() >= capacity {
            return Err(SeqError::CapacityExceeded { capacity });
        }
        let idx = self.entries.len();
        let hash = deterministic_hash(&event_id);
        self.entries.push((event_id, seq));
        insert_bucket_slot(&mut self.buckets, hash, idx);
        Ok(())
    }
}

/// Per-thread monotonic sequence log with idempotent `EventId` deduplication
/// and `Snapshot + Cursor` contiguous replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeqLog<K, T, S = HashSeenIndex<K>> {
    last_seq: Seq,
    snapshot_seq: Seq,
    head: usize,
    entries: Vec<SeqEntry<K, T>>,
    seen: S,
    max_entries: Option<usize>,
}

impl<K, T> Default for SeqLog<K, T, HashSeenIndex<K>> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, T> SeqLog<K, T, HashSeenIndex<K>> {
    /// Creates an empty sequence log starting at `Seq::ZERO`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            last_seq: Seq::ZERO,
            snapshot_seq: Seq::ZERO,
            head: 0,
            entries: Vec::new(),
            seen: HashSeenIndex::new(),
            max_entries: None,
        }
    }

    /// Creates a sequence log initialized at an existing `snapshot_seq`.
    #[must_use]
    pub const fn from_snapshot(snapshot_seq: Seq) -> Self {
        Self {
            last_seq: snapshot_seq,
            snapshot_seq,
            head: 0,
            entries: Vec::new(),
            seen: HashSeenIndex::new(),
            max_entries: None,
        }
    }

    /// Creates a sequence log initialized at `snapshot_seq` with pre-allocated capacity.
    #[must_use]
    pub fn from_snapshot_with_capacity(snapshot_seq: Seq, capacity: usize) -> Self {
        Self {
            last_seq: snapshot_seq,
            snapshot_seq,
            head: 0,
            entries: Vec::with_capacity(capacity),
            seen: HashSeenIndex::with_capacity(capacity),
            max_entries: None,
        }
    }
}

impl<K, T, S> SeqLog<K, T, S> {
    /// Creates a sequence log initialized at `snapshot_seq` with a custom `EventIdIndex`.
    #[must_use]
    pub fn from_snapshot_with_index(snapshot_seq: Seq, capacity: usize, seen: S) -> Self {
        Self {
            last_seq: snapshot_seq,
            snapshot_seq,
            head: 0,
            entries: Vec::with_capacity(capacity),
            seen,
            max_entries: None,
        }
    }

    /// Attaches an optional upper bound on retained entries after `snapshot_seq`.
    #[must_use]
    pub const fn with_max_entries(mut self, max_entries: usize) -> Self {
        self.max_entries = Some(max_entries);
        self
    }

    /// Returns the highest assigned `Seq` (or `Seq::ZERO` if empty).
    #[must_use]
    pub const fn last_seq(&self) -> Seq {
        self.last_seq
    }

    /// Returns the next `Seq` that would be assigned to a new event.
    pub const fn next_seq(&self) -> Result<Seq, SeqError> {
        self.last_seq.next()
    }

    /// Returns the compacted `Snapshot` sequence position.
    #[must_use]
    pub const fn snapshot_seq(&self) -> Seq {
        self.snapshot_seq
    }

    /// Returns the number of retained entries with `seq > snapshot_seq`.
    #[must_use]
    pub fn retained_len(&self) -> usize {
        self.entries.len().saturating_sub(self.head)
    }

    /// Reclaims storage from entries already superseded by `advance_snapshot`.
    pub fn compact(&mut self) {
        if self.head > 0 {
            let drain_end = self.head.min(self.entries.len());
            self.entries.drain(..drain_end);
            self.head = 0;
        }
    }

    /// Replays all retained entries with `seq > max(snapshot_seq, client_cursor)`
    /// in strictly ascending contiguous order.
    #[must_use]
    pub fn replay(&self, client_cursor: Cursor) -> &[SeqEntry<K, T>] {
        let floor = client_cursor.effective_floor(self.snapshot_seq);
        if floor >= self.last_seq {
            return &[];
        }
        let delta = floor.as_u64().saturating_sub(self.snapshot_seq.as_u64());
        let Ok(offset) = usize::try_from(delta) else {
            return &[];
        };
        let Some(start) = self.head.checked_add(offset) else {
            return &[];
        };
        match self.entries.get(start..) {
            Some(slice) => slice,
            None => &[],
        }
    }

    /// Advances `snapshot_seq` monotonically within `[snapshot_seq, last_seq]`
    /// and hides (or drops, when caught up) retained payloads at or before `new_snapshot_seq`.
    pub fn advance_snapshot(&mut self, new_snapshot_seq: Seq) -> Result<usize, SeqError> {
        if new_snapshot_seq < self.snapshot_seq || new_snapshot_seq > self.last_seq {
            return Err(SeqError::InvalidSnapshotSeq {
                current_snapshot: self.snapshot_seq,
                requested: new_snapshot_seq,
                last_seq: self.last_seq,
            });
        }
        let delta = new_snapshot_seq
            .as_u64()
            .saturating_sub(self.snapshot_seq.as_u64());
        let Ok(prune_count) = usize::try_from(delta) else {
            return Err(SeqError::InvalidSnapshotSeq {
                current_snapshot: self.snapshot_seq,
                requested: new_snapshot_seq,
                last_seq: self.last_seq,
            });
        };
        if prune_count > self.retained_len() {
            return Err(SeqError::InvalidSnapshotSeq {
                current_snapshot: self.snapshot_seq,
                requested: new_snapshot_seq,
                last_seq: self.last_seq,
            });
        }
        let Some(new_head) = self.head.checked_add(prune_count) else {
            return Err(SeqError::InvalidSnapshotSeq {
                current_snapshot: self.snapshot_seq,
                requested: new_snapshot_seq,
                last_seq: self.last_seq,
            });
        };
        if new_head == self.entries.len() {
            self.entries.clear();
            self.head = 0;
        } else {
            self.head = new_head;
        }
        self.snapshot_seq = new_snapshot_seq;
        Ok(prune_count)
    }
}

impl<K: Eq + Hash, T> SeqLog<K, T, HashSeenIndex<K>> {
    /// Restores a sequence log at `snapshot_seq` with previously persisted dedupe keys.
    pub fn from_snapshot_with_seen(
        snapshot_seq: Seq,
        seen: Vec<(K, Seq)>,
    ) -> Result<Self, SeqError> {
        let mut index = HashSeenIndex::with_capacity(seen.len());
        for (key, seq) in seen {
            if seq.is_zero() {
                return Err(SeqError::NonMonotonicSeq {
                    expected_after: Seq::ZERO,
                    actual: seq,
                });
            }
            if seq > snapshot_seq {
                return Err(SeqError::InvalidSnapshotSeq {
                    current_snapshot: Seq::ZERO,
                    requested: seq,
                    last_seq: snapshot_seq,
                });
            }
            if let Some(existing_seq) = index.lookup(&key) {
                return Err(SeqError::DuplicateEventId {
                    existing_seq,
                    duplicate_seq: seq,
                });
            }
            index.insert(key, seq)?;
        }
        Ok(Self {
            last_seq: snapshot_seq,
            snapshot_seq,
            head: 0,
            entries: Vec::new(),
            seen: index,
            max_entries: None,
        })
    }
}

impl<K, T, S: EventIdIndex<K>> SeqLog<K, T, S> {
    /// Returns the total number of tracked deduplication keys.
    #[must_use]
    pub fn seen_len(&self) -> usize {
        self.seen.len()
    }

    /// Looks up the assigned `Seq` for a previously seen `event_id`.
    #[must_use]
    pub fn lookup_event_id(&self, event_id: &K) -> Option<Seq> {
        self.seen.lookup(event_id)
    }
}

impl<K: Clone, T, S: EventIdIndex<K>> SeqLog<K, T, S> {
    /// Appends an event idempotently, returning either its newly assigned `Seq`
    /// or the existing `Seq` if `event_id` was already accepted.
    pub fn append(&mut self, event_id: K, payload: T) -> Result<AppendOutcome, SeqError> {
        if let Some(existing_seq) = self.seen.lookup(&event_id) {
            return Ok(AppendOutcome::Duplicate { existing_seq });
        }
        let seq = self.last_seq.next()?;
        if let Some(capacity) = self.max_entries
            && self.retained_len() >= capacity
        {
            return Err(SeqError::CapacityExceeded { capacity });
        }
        self.seen.insert(event_id.clone(), seq)?;
        self.entries.push(SeqEntry {
            seq,
            event_id,
            payload,
        });
        self.last_seq = seq;
        Ok(AppendOutcome::Appended { seq })
    }
}

fn insert_bucket_slot(buckets: &mut [Option<NonZeroUsize>], hash: u64, value_idx: usize) {
    let len = buckets.len();
    if len == 0 {
        return;
    }
    let Some(encoded) = encode_bucket_index(value_idx) else {
        return;
    };
    let mask = len - 1;
    let mut slot = (hash as usize) & mask;
    for _ in 0..len {
        if let Some(cell) = buckets.get_mut(slot)
            && cell.is_none()
        {
            *cell = Some(encoded);
            return;
        }
        slot = (slot + 1) & mask;
    }
}

/// Validates and filters a slice of persisted entries for replay after
/// `max(snapshot_seq, client_cursor)`.
pub fn filter_replay_slice<K: Eq + Hash, T>(
    entries: &[SeqEntry<K, T>],
    snapshot_seq: Seq,
    client_cursor: Cursor,
) -> Result<Vec<&SeqEntry<K, T>>, SeqError> {
    let floor = client_cursor.effective_floor(snapshot_seq);
    let mut prev_seq: Option<Seq> = None;
    let mut last_emitted: Option<Seq> = None;
    let mut result = Vec::with_capacity(entries.len());
    let bucket_len = bucket_len_for(entries.len());
    let mut seen_buckets: Vec<Option<NonZeroUsize>> = vec![None; bucket_len];

    for (idx, entry) in entries.iter().enumerate() {
        if entry.seq.is_zero() {
            return Err(SeqError::NonMonotonicSeq {
                expected_after: Seq::ZERO,
                actual: Seq::ZERO,
            });
        }
        if let Some(prev) = prev_seq
            && entry.seq <= prev
        {
            return Err(SeqError::NonMonotonicSeq {
                expected_after: prev,
                actual: entry.seq,
            });
        }
        let mask = bucket_len - 1;
        let mut slot = (deterministic_hash(&entry.event_id) as usize) & mask;
        for _ in 0..bucket_len {
            match seen_buckets.get(slot).copied().flatten() {
                Some(encoded) => {
                    let prior_idx = decode_bucket_index(encoded);
                    if let Some(prior) = entries.get(prior_idx)
                        && prior.event_id == entry.event_id
                    {
                        return Err(SeqError::DuplicateEventId {
                            existing_seq: prior.seq,
                            duplicate_seq: entry.seq,
                        });
                    }
                    slot = (slot + 1) & mask;
                }
                None => {
                    if let Some(cell) = seen_buckets.get_mut(slot) {
                        *cell = encode_bucket_index(idx);
                    }
                    break;
                }
            }
        }
        prev_seq = Some(entry.seq);

        if entry.seq > floor {
            let expected = match last_emitted {
                Some(emitted) => emitted.next()?,
                None => floor.next()?,
            };
            if entry.seq != expected {
                return Err(SeqError::SeqGap {
                    expected,
                    actual: entry.seq,
                });
            }
            result.push(entry);
            last_emitted = Some(entry.seq);
        }
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::{AppendOutcome, Cursor, Seq, SeqEntry, SeqError, SeqLog, filter_replay_slice};

    #[test]
    fn seq_next_increments_and_fails_closed_at_max() {
        assert_eq!(Seq::ZERO.next(), Ok(Seq::FIRST));
        assert_eq!(Seq::new(41).next(), Ok(Seq::new(42)));
        assert_eq!(Seq::MAX.next(), Err(SeqError::Overflow));
    }

    #[test]
    fn append_is_strictly_monotonic_and_deduplicates_idempotently() {
        let mut log = SeqLog::new();
        assert_eq!(
            log.append("ev-1", "first"),
            Ok(AppendOutcome::Appended { seq: Seq::new(1) })
        );
        assert_eq!(
            log.append("ev-2", "second"),
            Ok(AppendOutcome::Appended { seq: Seq::new(2) })
        );
        assert_eq!(
            log.append("ev-1", "duplicate-payload"),
            Ok(AppendOutcome::Duplicate {
                existing_seq: Seq::new(1),
            })
        );
        assert_eq!(log.last_seq(), Seq::new(2));
        assert_eq!(log.retained_len(), 2);
        assert_eq!(log.lookup_event_id(&"ev-1"), Some(Seq::new(1)));
    }

    #[test]
    fn append_fails_closed_at_u64_max_without_wrapping() {
        let mut log = SeqLog::from_snapshot(Seq::new(u64::MAX - 1));
        assert_eq!(
            log.append("ev-max", 1u8),
            Ok(AppendOutcome::Appended { seq: Seq::MAX })
        );
        assert_eq!(
            log.append("ev-max", 1u8),
            Ok(AppendOutcome::Duplicate {
                existing_seq: Seq::MAX,
            })
        );
        assert_eq!(log.append("ev-overflow", 2u8), Err(SeqError::Overflow));
        assert_eq!(log.last_seq(), Seq::MAX);
    }

    #[test]
    fn snapshot_compaction_and_cursor_replay_emit_contiguous_tail() {
        let mut log = SeqLog::new();
        assert_eq!(
            log.append("e1", 10),
            Ok(AppendOutcome::Appended { seq: Seq::new(1) })
        );
        assert_eq!(
            log.append("e2", 20),
            Ok(AppendOutcome::Appended { seq: Seq::new(2) })
        );
        assert_eq!(
            log.append("e3", 30),
            Ok(AppendOutcome::Appended { seq: Seq::new(3) })
        );
        assert_eq!(
            log.append("e4", 40),
            Ok(AppendOutcome::Appended { seq: Seq::new(4) })
        );

        assert_eq!(log.advance_snapshot(Seq::new(2)), Ok(2));
        assert_eq!(log.snapshot_seq(), Seq::new(2));
        assert_eq!(log.retained_len(), 2);
        assert_eq!(
            log.append("e1", 99),
            Ok(AppendOutcome::Duplicate {
                existing_seq: Seq::new(1),
            })
        );

        let replayed_behind = log.replay(Cursor::new(Seq::new(1)));
        let seqs_behind: Vec<u64> = replayed_behind.iter().map(|e| e.seq.as_u64()).collect();
        assert_eq!(seqs_behind, vec![3, 4]);

        let replayed_ahead = log.replay(Cursor::new(Seq::new(3)));
        let seqs_ahead: Vec<u64> = replayed_ahead.iter().map(|e| e.seq.as_u64()).collect();
        assert_eq!(seqs_ahead, vec![4]);

        let replayed_caught_up = log.replay(Cursor::new(Seq::new(4)));
        assert!(replayed_caught_up.is_empty());

        let replayed_future = log.replay(Cursor::new(Seq::new(99)));
        assert!(replayed_future.is_empty());
    }

    #[test]
    fn filter_replay_slice_rejects_gaps_non_monotonic_and_duplicate_ids() {
        let valid = vec![
            SeqEntry {
                seq: Seq::new(2),
                event_id: "e2",
                payload: 2,
            },
            SeqEntry {
                seq: Seq::new(3),
                event_id: "e3",
                payload: 3,
            },
            SeqEntry {
                seq: Seq::new(4),
                event_id: "e4",
                payload: 4,
            },
        ];
        let out = filter_replay_slice(&valid, Seq::new(2), Cursor::new(Seq::new(1)));
        assert_eq!(
            out.map(|v| v.into_iter().map(|e| e.seq.as_u64()).collect::<Vec<_>>()),
            Ok(vec![3, 4])
        );

        let gapped = vec![
            SeqEntry {
                seq: Seq::new(2),
                event_id: "e2",
                payload: 2,
            },
            SeqEntry {
                seq: Seq::new(4),
                event_id: "e4",
                payload: 4,
            },
        ];
        assert_eq!(
            filter_replay_slice(&gapped, Seq::new(2), Cursor::ZERO),
            Err(SeqError::SeqGap {
                expected: Seq::new(3),
                actual: Seq::new(4),
            })
        );

        let duplicate_id = vec![
            SeqEntry {
                seq: Seq::new(1),
                event_id: "dup",
                payload: 1,
            },
            SeqEntry {
                seq: Seq::new(2),
                event_id: "dup",
                payload: 2,
            },
        ];
        assert_eq!(
            filter_replay_slice(&duplicate_id, Seq::ZERO, Cursor::ZERO),
            Err(SeqError::DuplicateEventId {
                existing_seq: Seq::new(1),
                duplicate_seq: Seq::new(2),
            })
        );
    }

    #[test]
    fn large_log_append_and_replay_scale_linearly() {
        let count = 20_000u64;
        let mut log: SeqLog<String, u64> = SeqLog::new();
        let mut entries = Vec::with_capacity(20_000);
        for i in 1..=count {
            let id = format!("event-{i:012}");
            assert_eq!(
                log.append(id.clone(), i),
                Ok(AppendOutcome::Appended { seq: Seq::new(i) })
            );
            entries.push(SeqEntry {
                seq: Seq::new(i),
                event_id: id,
                payload: i,
            });
        }
        assert_eq!(
            log.append("event-000000012345".to_owned(), 0),
            Ok(AppendOutcome::Duplicate {
                existing_seq: Seq::new(12_345),
            })
        );
        let filtered = filter_replay_slice(&entries, Seq::new(10_000), Cursor::ZERO);
        assert_eq!(filtered.map(|v| v.len()), Ok(10_000));
    }
}
