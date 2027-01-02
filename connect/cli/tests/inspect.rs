use std::process::Command;

#[test]
fn only_public_fields_and_no_partial_results() {
    let inspect = |second: &str| {
        Command::new(env!("CARGO_BIN_EXE_volts-connect"))
            .args(["inspect", "../fixtures/kafka_inbound.json", second])
            .output()
            .unwrap()
    };
    let bad = inspect("../fixtures/reject_secret_literal.json");
    assert!(!bad.status.success());
    assert!(bad.stdout.is_empty());
    let good = inspect("../fixtures/clickhouse_outbound.json");
    assert!(good.status.success());
    let report: serde_json::Value = serde_json::from_slice(&good.stdout).unwrap();
    let rows = report["routes"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(row.as_object().unwrap().len(), 6);
        for key in [
            "id",
            "direction",
            "topic",
            "adapter",
            "profile",
            "signature",
        ] {
            assert!(row[key].is_string());
        }
    }
}
