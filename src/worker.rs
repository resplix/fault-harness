//! Worker protocol and reference implementation for the WAL crash campaign.

use std::{
    io::{self, BufRead, Write},
    path::Path,
};

use serde::{Deserialize, Serialize};
use wal_rs::{AppendOutcome, WalError, Writer, WriterOptions};

use crate::CrashPoint;

// These payloads each exceed half the 64-byte segment size when framed.
pub(crate) const PAYLOADS: [&[u8]; 3] = [
    b"checkpoint-000000",
    b"checkpoint-000001",
    b"checkpoint-000002",
];

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub(crate) enum Event {
    Ack { sequence: u64 },
    Barrier { phase: CrashPoint },
    Recovered { snapshot: Snapshot },
    Corrupt,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct Snapshot {
    pub durable_end: u64,
    pub next_sequence: u64,
    pub records: Vec<Record>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct Record {
    pub sequence: u64,
    pub payload: Vec<u8>,
}

pub fn run_reference_worker(mode: &str, dir: &Path) -> io::Result<()> {
    let mut output = io::stdout().lock();
    let mut writer = match Writer::open_with_options(
        dir,
        WriterOptions {
            max_segment_bytes: 64,
            ..WriterOptions::default()
        },
    ) {
        Ok(writer) => writer,
        Err(WalError::MidLogCorruption { .. }) if mode == "replay" => {
            return emit(&mut output, &Event::Corrupt);
        }
        Err(error) => return Err(io::Error::other(error)),
    };

    match mode {
        "write" => write_with_barriers(&mut writer, &mut output),
        "replay" => emit_snapshot(&writer, &mut output),
        "resume" => {
            append(&mut writer, 2)?;
            commit(&mut writer)?;
            emit_snapshot(&writer, &mut output)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unknown WAL worker mode",
        )),
    }
}

fn write_with_barriers(writer: &mut Writer, output: &mut impl Write) -> io::Result<()> {
    let mut input = io::stdin().lock();
    append(writer, 0)?;
    commit(writer)?;
    emit(output, &Event::Ack { sequence: 0 })?;
    barrier(&mut input, output, CrashPoint::BeforeAppend)?;
    append(writer, 1)?;
    barrier(&mut input, output, CrashPoint::BeforeSync)?;
    commit(writer)?;
    barrier(&mut input, output, CrashPoint::BeforeAck)?;
    emit(output, &Event::Ack { sequence: 1 })?;
    barrier(&mut input, output, CrashPoint::AfterAck)
}

fn barrier(input: &mut impl BufRead, output: &mut impl Write, phase: CrashPoint) -> io::Result<()> {
    emit(output, &Event::Barrier { phase })?;
    let mut line = String::new();
    input.read_line(&mut line)?;
    if line.trim_end() != "continue" {
        return Err(io::Error::other("expected continue at the crash barrier"));
    }
    Ok(())
}

fn append(writer: &mut Writer, sequence: u64) -> io::Result<()> {
    if writer.next_sequence_id() != sequence {
        return Err(io::Error::other(format!(
            "expected next sequence {sequence}"
        )));
    }
    match writer
        .append(PAYLOADS[sequence as usize].to_vec())
        .map_err(io::Error::other)?
    {
        AppendOutcome::WrittenNotSynced => Ok(()),
        outcome => Err(io::Error::other(format!("append failed: {outcome:?}"))),
    }
}

fn commit(writer: &mut Writer) -> io::Result<()> {
    match writer.sync().map_err(io::Error::other)? {
        AppendOutcome::Durable => Ok(()),
        outcome => Err(io::Error::other(format!("commit failed: {outcome:?}"))),
    }
}

fn emit_snapshot(writer: &Writer, output: &mut impl Write) -> io::Result<()> {
    let records = writer
        .replay()
        .map(|frame| {
            frame.map(|frame| Record {
                sequence: frame.sequence_id,
                payload: frame.payload,
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(io::Error::other)?;
    emit(
        output,
        &Event::Recovered {
            snapshot: Snapshot {
                durable_end: writer.durable_end(),
                next_sequence: writer.next_sequence_id(),
                records,
            },
        },
    )
}

fn emit(output: &mut impl Write, event: &Event) -> io::Result<()> {
    serde_json::to_writer(&mut *output, event)?;
    output.write_all(b"\n")?;
    output.flush()
}
