use std::{fs, io, path::Path};

use serde::Serialize;
use wal_rs::HEADER_LEN;

use crate::{
    CampaignOptions, CrashPoint,
    faults::storage::{assert_same_file, corrupt_confirmed_payload, inject_torn_tail},
    oracle::integrity::verify,
    supervisor::WorkerProcess,
    worker::{Event, Snapshot},
};

#[derive(Debug, Serialize)]
pub struct CampaignReport {
    pub cases: Vec<CaseReport>,
}

#[derive(Debug, Serialize)]
pub struct CaseReport {
    pub name: &'static str,
    pub crash_point: CrashPoint,
    pub acknowledged: usize,
    pub recovered: Vec<u64>,
    pub result: CaseResult,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CaseResult {
    Recovered,
    RepairedTail,
    RejectedCorruption,
}

const PHASES: [CrashPoint; 4] = [
    CrashPoint::BeforeAppend,
    CrashPoint::BeforeSync,
    CrashPoint::BeforeAck,
    CrashPoint::AfterAck,
];

enum Damage {
    None,
    Torn(usize),
    Committed,
}

/// Runs the fixed WAL crash suite in disposable directories.
pub fn run_wal_campaign(options: &CampaignOptions) -> io::Result<CampaignReport> {
    if options.step_timeout.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "step timeout must be greater than zero",
        ));
    }
    let scenarios = [
        ("before_append", CrashPoint::BeforeAppend, Damage::None),
        ("before_sync", CrashPoint::BeforeSync, Damage::None),
        ("before_ack", CrashPoint::BeforeAck, Damage::None),
        ("after_ack", CrashPoint::AfterAck, Damage::None),
        (
            "torn_header",
            CrashPoint::AfterAck,
            Damage::Torn(HEADER_LEN / 2),
        ),
        (
            "torn_payload",
            CrashPoint::AfterAck,
            Damage::Torn(HEADER_LEN + 3),
        ),
        (
            "committed_corruption",
            CrashPoint::AfterAck,
            Damage::Committed,
        ),
    ];
    let mut cases = Vec::with_capacity(scenarios.len());
    for (name, crash_point, damage) in scenarios {
        let result = run_case(options, name, crash_point, damage).map_err(|error| {
            io::Error::new(error.kind(), format!("campaign case {name}: {error}"))
        })?;
        cases.push(result);
    }
    Ok(CampaignReport { cases })
}

fn run_case(
    options: &CampaignOptions,
    name: &'static str,
    crash_point: CrashPoint,
    damage: Damage,
) -> io::Result<CaseReport> {
    let dir = tempfile::tempdir()?;
    let dir = dir.path();
    let acknowledged = crash(options, dir, crash_point)?;
    let mut report = CaseReport {
        name,
        crash_point,
        acknowledged,
        recovered: Vec::new(),
        result: CaseResult::Recovered,
    };

    let original_tail_size = match damage {
        Damage::None => None,
        Damage::Torn(bytes) => Some(inject_torn_tail(dir, bytes)?),
        Damage::Committed => {
            let bytes = corrupt_confirmed_payload(dir)?;
            if !matches!(read_worker(options, "replay", dir)?, Event::Corrupt) {
                return Err(io::Error::other("worker accepted committed corruption"));
            }
            assert_same_file(&dir.join("seg-0.wal"), &bytes)?;
            report.result = CaseResult::RejectedCorruption;
            return Ok(report);
        }
    };

    let (expected_count, next_sequence) = match crash_point {
        CrashPoint::BeforeAppend => (1, 1),
        CrashPoint::BeforeSync => (1, 2),
        CrashPoint::BeforeAck | CrashPoint::AfterAck => (2, 2),
    };
    let snapshot = expect_snapshot(read_worker(options, "replay", dir)?)?;
    verify(&snapshot, expected_count, next_sequence)?;
    report.recovered = snapshot
        .records
        .iter()
        .map(|record| record.sequence)
        .collect();
    if let Some(size) = original_tail_size {
        if fs::metadata(dir.join("seg-1.wal"))?.len() != size {
            return Err(io::Error::other(
                "the worker did not truncate the torn tail",
            ));
        }
        let resumed = expect_snapshot(read_worker(options, "resume", dir)?)?;
        verify(&resumed, 3, 3)?;
        report.result = CaseResult::RepairedTail;
    }
    Ok(report)
}

fn crash(options: &CampaignOptions, dir: &Path, target: CrashPoint) -> io::Result<usize> {
    let mut worker = WorkerProcess::start(&options.worker, "write", dir, options.step_timeout)?;
    expect_ack(worker.next()?, 0)?;
    let mut acknowledged = 1;
    for phase in PHASES {
        if phase == CrashPoint::AfterAck {
            expect_ack(worker.next()?, 1)?;
            acknowledged += 1;
        }
        match worker.next()? {
            Event::Barrier { phase: actual } if actual == phase => {}
            event => {
                return Err(io::Error::other(format!(
                    "expected barrier {phase:?}, got {event:?}"
                )));
            }
        }
        if phase == target {
            worker.kill()?;
            return Ok(acknowledged);
        }
        worker.resume()?;
    }
    unreachable!("every crash point has a worker barrier")
}

fn read_worker(options: &CampaignOptions, mode: &str, dir: &Path) -> io::Result<Event> {
    let worker = WorkerProcess::start(&options.worker, mode, dir, options.step_timeout)?;
    let event = worker.next()?;
    worker.finish()?;
    Ok(event)
}

fn expect_ack(event: Event, expected: u64) -> io::Result<()> {
    match event {
        Event::Ack { sequence } if sequence == expected => Ok(()),
        event => Err(io::Error::other(format!(
            "expected ack {expected}, got {event:?}"
        ))),
    }
}

fn expect_snapshot(event: Event) -> io::Result<Snapshot> {
    match event {
        Event::Recovered { snapshot } => Ok(snapshot),
        event => Err(io::Error::other(format!(
            "expected a recovery report, got {event:?}"
        ))),
    }
}
