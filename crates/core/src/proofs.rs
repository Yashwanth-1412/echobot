use crate::seq::{
    AppendOutcome, Cursor, EventIdIndex, FixedHashSeenIndex, HashSeenIndex, Seq, SeqEntry,
    SeqError, SeqLog, filter_replay_slice,
};

use super::saturating_add;

#[kani::proof]
fn saturating_add_is_monotonic() {
    let a: u32 = kani::any();
    let b: u32 = kani::any();
    let sum = saturating_add(a, b);
    assert!(sum >= a);
    assert!(sum >= b);
}

#[kani::proof]
fn seq_next_strictly_monotonic_and_overflow_fails_closed() {
    let raw: u64 = kani::any();
    let seq = Seq::new(raw);
    match seq.next() {
        Ok(next) => {
            assert!(raw < u64::MAX);
            assert!(next > seq);
            assert_eq!(next.as_u64(), raw + 1);
            assert!(!next.is_zero());
        }
        Err(SeqError::Overflow) => {
            assert_eq!(raw, u64::MAX);
        }
        Err(_) => {
            assert!(false);
        }
    }
}

#[kani::proof]
#[kani::unwind(9)]
fn hash_seen_index_dynamic_rehash_preserves_all_keys() {
    let k0: u8 = kani::any();
    let k1: u8 = kani::any();
    let k2: u8 = kani::any();
    let probe: u8 = kani::any();
    kani::assume(k0 != k1 && k0 != k2 && k1 != k2);

    let mut index: HashSeenIndex<u8> = HashSeenIndex::new();
    assert_eq!(index.lookup(&k0), None);
    assert_eq!(index.insert(k0, Seq::new(1)), Ok(()));
    assert_eq!(index.insert(k1, Seq::new(2)), Ok(()));
    assert_eq!(index.insert(k2, Seq::new(3)), Ok(()));
    assert_eq!(index.len(), 3);
    assert_eq!(index.lookup(&k0), Some(Seq::new(1)));
    assert_eq!(index.lookup(&k1), Some(Seq::new(2)));
    assert_eq!(index.lookup(&k2), Some(Seq::new(3)));
    if probe != k0 && probe != k1 && probe != k2 {
        assert_eq!(index.lookup(&probe), None);
    }
}

#[kani::proof]
#[kani::unwind(5)]
fn seq_log_append_monotonic_overflow_fail_closed_and_idempotent_dedupe() {
    let start_seq: u64 = kani::any();
    let ids: [u8; 3] = kani::any();
    let mut log: SeqLog<u8, (), FixedHashSeenIndex<u8, 8>> =
        SeqLog::from_snapshot_with_index(Seq::new(start_seq), 3, FixedHashSeenIndex::new());

    let mut i = 0;
    while i < ids.len() {
        let id = ids[i];
        let prev_last = log.last_seq();
        let prev_retained = log.retained_len();
        let prev_seen = log.seen_len();
        let existing = log.lookup_event_id(&id);

        match log.append(id, ()) {
            Ok(AppendOutcome::Duplicate { existing_seq }) => {
                assert_eq!(existing, Some(existing_seq));
                assert_eq!(log.last_seq(), prev_last);
                assert_eq!(log.retained_len(), prev_retained);
                assert_eq!(log.seen_len(), prev_seen);
            }
            Ok(AppendOutcome::Appended { seq }) => {
                assert_eq!(existing, None);
                assert!(prev_last < Seq::MAX);
                assert_eq!(seq.as_u64(), prev_last.as_u64() + 1);
                assert!(seq > prev_last);
                assert!(!seq.is_zero());
                assert_eq!(log.last_seq(), seq);
                assert_eq!(log.retained_len(), prev_retained + 1);
                assert_eq!(log.seen_len(), prev_seen + 1);
                assert_eq!(log.lookup_event_id(&id), Some(seq));
            }
            Err(SeqError::Overflow) => {
                assert_eq!(existing, None);
                assert_eq!(prev_last, Seq::MAX);
                assert_eq!(log.last_seq(), prev_last);
                assert_eq!(log.retained_len(), prev_retained);
                assert_eq!(log.seen_len(), prev_seen);
            }
            Err(_) => {
                assert!(false);
            }
        }
        i += 1;
    }
}

#[kani::proof]
#[kani::unwind(5)]
fn seq_log_dedupe_survives_snapshot_compaction() {
    let initial_snapshot: u64 = kani::any();
    kani::assume(initial_snapshot <= u64::MAX - 2);
    let id0: u8 = kani::any();
    let id1: u8 = kani::any();
    let snapshot_advance: u8 = kani::any();
    kani::assume(snapshot_advance <= 2);

    let mut log: SeqLog<u8, (), FixedHashSeenIndex<u8, 8>> =
        SeqLog::from_snapshot_with_index(Seq::new(initial_snapshot), 3, FixedHashSeenIndex::new());
    let first_outcome = log.append(id0, ());
    assert!(matches!(first_outcome, Ok(AppendOutcome::Appended { .. })));
    let first_seq = match first_outcome {
        Ok(outcome) => outcome.seq(),
        Err(_) => {
            assert!(false);
            return;
        }
    };
    let second_outcome = log.append(id1, ());
    assert!(second_outcome.is_ok());

    let last_before = log.last_seq();
    let target_snapshot = Seq::new(initial_snapshot + u64::from(snapshot_advance));
    let snap_result = log.advance_snapshot(target_snapshot);
    if target_snapshot <= last_before {
        assert!(snap_result.is_ok());
        assert_eq!(log.snapshot_seq(), target_snapshot);
    } else {
        assert!(matches!(
            snap_result,
            Err(SeqError::InvalidSnapshotSeq { .. })
        ));
    }

    let dup_outcome = log.append(id0, ());
    assert_eq!(
        dup_outcome,
        Ok(AppendOutcome::Duplicate {
            existing_seq: first_seq,
        })
    );
    assert_eq!(log.last_seq(), last_before);
}

#[kani::proof]
#[kani::unwind(5)]
fn seq_log_snapshot_and_cursor_replay_is_sound() {
    let initial_snapshot: u64 = kani::any();
    kani::assume(initial_snapshot <= u64::MAX - 3);
    let ids: [u8; 3] = kani::any();
    let snapshot_advance: u8 = kani::any();
    kani::assume(snapshot_advance <= 3);
    let client_cursor_raw: u64 = kani::any();

    let mut log: SeqLog<u8, (), FixedHashSeenIndex<u8, 8>> =
        SeqLog::from_snapshot_with_index(Seq::new(initial_snapshot), 3, FixedHashSeenIndex::new());

    let mut i = 0;
    while i < ids.len() {
        let outcome = log.append(ids[i], ());
        assert!(outcome.is_ok());
        i += 1;
    }

    let target_snapshot = Seq::new(initial_snapshot + u64::from(snapshot_advance));
    let last_before_snapshot = log.last_seq();
    let snap_result = log.advance_snapshot(target_snapshot);
    if target_snapshot <= last_before_snapshot {
        assert!(snap_result.is_ok());
        assert_eq!(log.snapshot_seq(), target_snapshot);
    } else {
        assert!(matches!(
            snap_result,
            Err(SeqError::InvalidSnapshotSeq { .. })
        ));
    }

    let replayed = log.replay(Cursor::new(Seq::new(client_cursor_raw)));
    let floor = if client_cursor_raw >= log.snapshot_seq().as_u64() {
        client_cursor_raw
    } else {
        log.snapshot_seq().as_u64()
    };

    if floor >= log.last_seq().as_u64() {
        assert!(replayed.is_empty());
    } else {
        let expected_len = (log.last_seq().as_u64() - floor) as usize;
        assert_eq!(replayed.len(), expected_len);
        assert_eq!(replayed[0].seq.as_u64(), floor + 1);

        let mut idx = 0;
        while idx < replayed.len() {
            assert!(replayed[idx].seq.as_u64() > floor);
            assert_eq!(replayed[idx].seq.as_u64(), floor + 1 + idx as u64);
            let mut prev_idx = 0;
            while prev_idx < idx {
                assert_ne!(replayed[prev_idx].event_id, replayed[idx].event_id);
                prev_idx += 1;
            }
            idx += 1;
        }
        assert_eq!(replayed[replayed.len() - 1].seq, log.last_seq());
    }
}

#[kani::proof]
#[kani::unwind(5)]
fn filter_replay_slice_is_strictly_ascending_gap_free_and_deduplicated() {
    let entries = [
        SeqEntry {
            seq: Seq::new(kani::any()),
            event_id: kani::any::<u8>(),
            payload: (),
        },
        SeqEntry {
            seq: Seq::new(kani::any()),
            event_id: kani::any::<u8>(),
            payload: (),
        },
        SeqEntry {
            seq: Seq::new(kani::any()),
            event_id: kani::any::<u8>(),
            payload: (),
        },
    ];
    let snapshot_seq: u64 = kani::any();
    let client_cursor: u64 = kani::any();
    let floor = if client_cursor >= snapshot_seq {
        client_cursor
    } else {
        snapshot_seq
    };

    if let Ok(emitted) = filter_replay_slice(
        &entries,
        Seq::new(snapshot_seq),
        Cursor::new(Seq::new(client_cursor)),
    ) {
        let mut idx = 0;
        while idx < emitted.len() {
            assert!(emitted[idx].seq.as_u64() > floor);
            if idx == 0 {
                assert!(floor < u64::MAX);
                assert_eq!(emitted[idx].seq.as_u64(), floor + 1);
            } else {
                assert_eq!(emitted[idx].seq.as_u64(), emitted[idx - 1].seq.as_u64() + 1);
            }
            let mut prev_idx = 0;
            while prev_idx < idx {
                assert_ne!(emitted[prev_idx].event_id, emitted[idx].event_id);
                prev_idx += 1;
            }
            idx += 1;
        }
    }
}
