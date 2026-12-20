#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v03_verify_default() {
    volts_broker::verify_v03().await.expect("V03 oracle");
}
