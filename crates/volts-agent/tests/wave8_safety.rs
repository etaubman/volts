//! Wave 8 volts-agent safety module smoke tests.

use volts_agent::{
    copilot_isolation_finding, topic_grant_matches, AgentQuotaRegistry, AsyncTaskRegistry,
    DestructiveAdminAction, DualControlTicket, Severity,
};

#[test]
fn topic_wildcard_and_quota_exports_coherent() {
    assert!(topic_grant_matches("agent.*", "agent.copilot.query").unwrap());
    let reg = AgentQuotaRegistry::new(Default::default());
    reg.admit_publish("smoke").unwrap();
}

#[test]
fn copilot_isolation_finding_info() {
    let f = copilot_isolation_finding(20, 0).expect("finding");
    assert_eq!(f.severity, Severity::Info);
}

#[test]
fn dual_control_ticket_wave8() {
    let t = DualControlTicket::begin(DestructiveAdminAction::DemoReset, "a", 60_000).unwrap();
    t.confirm("b").unwrap().validate().unwrap();
}

#[tokio::test]
async fn async_registry_no_leak_smoke() {
    let reg = AsyncTaskRegistry::default();
    let h = reg.spawn_tracked(async {});
    h.await.unwrap();
    assert_eq!(reg.leaked_estimate(), 0);
}
