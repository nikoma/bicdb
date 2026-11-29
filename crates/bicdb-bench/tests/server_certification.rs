//! The certification budget measures RSS for the entire test process.
//! Keep other benchmark workloads out of this process.
use bicdb_bench::{default_bench_path, run_server_certification};

#[test]
fn server_certification_ci_profile_covers_required_scenarios() {
    let report = run_server_certification(
        default_bench_path("server-cert-report-test"),
        "ci",
        4,
        2,
        10,
    )
    .unwrap();

    assert_eq!(report.mode, "server-certification");
    assert!(report.passed, "{:?}", report.scenarios);
    assert_eq!(report.scenarios.len(), 5);
    assert!(report
        .scenarios
        .iter()
        .any(|scenario| scenario.scenario == "idle-pooled"));
    assert!(report
        .scenarios
        .iter()
        .any(|scenario| scenario.scenario == "read-only"));
    assert!(report
        .scenarios
        .iter()
        .any(|scenario| scenario.scenario == "mixed"
            && scenario.report.final_patient_count == Some(200 + scenario.report.insert_queries)));
    assert!(report
        .scenarios
        .iter()
        .any(|scenario| scenario.scenario == "cancel-contention"
            && scenario.report.server_canceled_queries == 1));
    assert!(report
        .scenarios
        .iter()
        .any(|scenario| scenario.scenario == "churn"));

    let json = report.to_json().unwrap();
    assert!(json.contains("\"mode\": \"server-certification\""));
    assert!(json.contains("\"budget\""));

    let csv = report.to_csv();
    assert!(csv.starts_with("mode,profile,cert_passed,idle_soak_ms,scenario"));
    assert!(csv.contains("cancel-contention"));

    let markdown = report.to_markdown();
    assert!(markdown.contains("# BicDB Server Certification"));
    assert!(markdown.contains("## Budgets"));
}
