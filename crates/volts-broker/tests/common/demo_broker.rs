use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use volts_broker::demo::{DemoConfig, DemoState};
use volts_broker::{BrokerConfig, BrokerRuntime};

pub struct DemoBroker {
    pub rt: Arc<BrokerRuntime>,
    pub ws_addr: std::net::SocketAddr,
    pub admin_addr: std::net::SocketAddr,
    pub ready: Arc<AtomicBool>,
    admin_task: tokio::task::JoinHandle<anyhow::Result<()>>,
    ws_task: tokio::task::JoinHandle<anyhow::Result<()>>,
}

impl Drop for DemoBroker {
    fn drop(&mut self) {
        self.ready.store(false, Ordering::Relaxed);
        self.rt.mark_shutting_down();
        self.admin_task.abort();
        self.ws_task.abort();
    }
}

pub async fn spawn_demo() -> DemoBroker {
    let ws_addr = super::http::free_addr();
    let admin_addr = super::http::free_addr();
    let demo_cfg = DemoConfig {
        seed: DemoConfig::DEFAULT_SEED,
    };
    let config = BrokerConfig {
        ws_bind: ws_addr,
        admin_bind: admin_addr,
        demo: Some(demo_cfg),
        generation: "wave10-demo".into(),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let demo = DemoState::new(demo_cfg);
    volts_broker::demo::seed_demo_showcase(&rt.topics, &rt.counters, &demo)
        .await
        .unwrap();
    let ready = Arc::new(AtomicBool::new(true));
    let admin_state = rt.app_state(ready.clone(), Some(demo.clone()));
    let ws_state = rt.app_state(ready.clone(), Some(demo));
    let admin_task = tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_admin(admin_state).await }
    });
    let ws_task = tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    DemoBroker {
        rt,
        ws_addr,
        admin_addr,
        ready,
        admin_task,
        ws_task,
    }
}
