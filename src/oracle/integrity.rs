use std::io;

use wal_rs::HEADER_LEN;

use crate::worker::{PAYLOADS, Snapshot};

pub(crate) fn verify(snapshot: &Snapshot, count: usize, next_sequence: u64) -> io::Result<()> {
    let expected_end: u64 = PAYLOADS[..count]
        .iter()
        .map(|payload| (HEADER_LEN + payload.len()) as u64)
        .sum();
    if snapshot.next_sequence != next_sequence || snapshot.durable_end != expected_end {
        return Err(io::Error::other(format!(
            "expected durable end {expected_end} and next sequence {next_sequence}, got {} and {}",
            snapshot.durable_end, snapshot.next_sequence
        )));
    }
    if snapshot.records.len() != count {
        return Err(io::Error::other(format!(
            "expected {count} durable records, got {}",
            snapshot.records.len()
        )));
    }
    for (sequence, record) in snapshot.records.iter().enumerate() {
        if record.sequence != sequence as u64 || record.payload != PAYLOADS[sequence] {
            return Err(io::Error::other(format!(
                "durable record {sequence} is missing, reordered, duplicated, or damaged"
            )));
        }
    }
    Ok(())
}
