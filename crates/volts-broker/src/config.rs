use std::net::SocketAddr;

#[derive(Debug, Clone)]
pub struct BrokerConfig {
    pub ws_bind: SocketAddr,
    pub admin_bind: SocketAddr,
    pub generation: String,
    pub topic_name: String,
    pub topic_id: String,
    pub hello_timeout_secs: u64,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            ws_bind: "127.0.0.1:9000".parse().expect("parse"),
            admin_bind: "127.0.0.1:9100".parse().expect("parse"),
            generation: "g1".into(),
            topic_name: "orders".into(),
            topic_id: "orders-fixture".into(),
            hello_timeout_secs: 5,
        }
    }
}
