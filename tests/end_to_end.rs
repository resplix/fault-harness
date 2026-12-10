use std::process::Command;

#[test]
fn cli_emits_a_machine_readable_report() {
    let output = Command::new(env!("CARGO_BIN_EXE_fault-harness"))
        .arg("wal-crash")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["cases"].as_array().unwrap().len(), 7);
    assert_eq!(report["cases"][2]["name"], "before_ack");
    assert_eq!(report["cases"][2]["acknowledged"], 1);
    assert_eq!(report["cases"][2]["recovered"], serde_json::json!([0, 1]));
}

#[test]
fn cli_rejects_an_invalid_timeout() {
    let output = Command::new(env!("CARGO_BIN_EXE_fault-harness"))
        .args(["wal-crash", "--timeout-ms", "0"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("step timeout"));
    assert!(output.stdout.is_empty());
}
