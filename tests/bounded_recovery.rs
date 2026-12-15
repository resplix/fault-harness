use std::fs;
use std::io::Write;

use wal_rs::{AppendOutcome, WalError, Writer, WriterOptions};

fn write_and_reclaim_helper(dir: &std::path::Path) {
    let options = WriterOptions {
        max_segment_bytes: 64,
        max_payload_bytes: 32,
    };
    let mut writer = Writer::open_bounded(dir, options, 96).unwrap();
    for seq in 0..3 {
        assert!(matches!(
            writer.append(vec![seq as u8; 12]).unwrap(),
            AppendOutcome::WrittenNotSynced
        ));
    }
    assert!(matches!(writer.sync().unwrap(), AppendOutcome::Durable));
    assert_eq!(writer.reclaim_before(2).unwrap(), 64);
    assert!(matches!(
        writer.append(vec![3u8; 12]).unwrap(),
        AppendOutcome::WrittenNotSynced
    ));
    assert!(matches!(writer.sync().unwrap(), AppendOutcome::Durable));
    // Leave an unsynced torn-to-be tail on disk before exiting/reopening.
    assert!(matches!(
        writer.append(vec![4u8; 12]).unwrap(),
        AppendOutcome::WrittenNotSynced
    ));
}

#[test]
fn bounded_spool_recovers_retained_origin_and_repairs_torn_tail() {
    let dir = tempfile::tempdir().unwrap();
    write_and_reclaim_helper(dir.path());

    // Simulate a torn write on the active tail segment after reclamation.
    let seg2 = dir.path().join("seg-2.wal");
    let mut file = fs::OpenOptions::new().append(true).open(&seg2).unwrap();
    file.write_all(&[0x32, 0x50, 0x53, 0x52, 0x05]).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let options = WriterOptions {
        max_segment_bytes: 64,
        max_payload_bytes: 32,
    };
    let mut reopened = Writer::open_bounded(dir.path(), options, 96).unwrap();
    assert_eq!(reopened.first_sequence_id(), 2);
    assert_eq!(reopened.durable_next_sequence_id(), 4);
    assert_eq!(reopened.next_sequence_id(), 5);
    assert!(matches!(
        reopened.replay_from(1),
        Err(WalError::SequenceReclaimed {
            sequence: 1,
            first: 2
        })
    ));
    let frames: Vec<_> = reopened.replay().map(|r| r.unwrap()).collect();
    let seqs: Vec<u64> = frames.iter().map(|f| f.sequence_id).collect();
    assert_eq!(seqs, vec![2, 3]);
    assert!(matches!(reopened.sync().unwrap(), AppendOutcome::Durable));
    assert_eq!(reopened.durable_next_sequence_id(), 5);
}
