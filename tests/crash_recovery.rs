use std::path::PathBuf;

use fault_harness::{CampaignOptions, CaseResult, DEFAULT_STEP_TIMEOUT, run_wal_campaign};

#[test]
fn crashes_restarts_and_checks_all_wal_boundaries() {
    let report = run_wal_campaign(&CampaignOptions {
        worker: PathBuf::from(env!("CARGO_BIN_EXE_fault-harness")),
        step_timeout: DEFAULT_STEP_TIMEOUT,
    })
    .unwrap();
    assert_eq!(report.cases.len(), 7);
    let expected = [
        ("before_append", 1, &[0][..], CaseResult::Recovered),
        ("before_sync", 1, &[0][..], CaseResult::Recovered),
        ("before_ack", 1, &[0, 1][..], CaseResult::Recovered),
        ("after_ack", 2, &[0, 1][..], CaseResult::Recovered),
        ("torn_header", 2, &[0, 1][..], CaseResult::RepairedTail),
        ("torn_payload", 2, &[0, 1][..], CaseResult::RepairedTail),
        (
            "committed_corruption",
            2,
            &[][..],
            CaseResult::RejectedCorruption,
        ),
    ];
    for (case, (name, ack, recovered, result)) in report.cases.iter().zip(expected) {
        assert_eq!(case.name, name);
        assert_eq!(case.acknowledged, ack);
        assert_eq!(case.recovered, recovered);
        assert_eq!(case.result, result);
    }
}
