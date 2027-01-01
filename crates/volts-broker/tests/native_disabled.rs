//! A JSON-only binary must reject pilot configurations before creating a root.
#![cfg(not(feature = "native-codecs"))]

use volts_broker::{BrokerConfig, BrokerRuntime};

#[test]
fn native_switches_require_an_explicit_build() {
    let dir = tempfile::tempdir().unwrap();
    for cfg in [
        BrokerConfig {
            codec_registry: true,
            codec_layouts: vec![include_bytes!("../../../spec/sbe/v1/quote.layout.json").to_vec()],
            ..Default::default()
        },
        BrokerConfig {
            enable_protobuf: true,
            ..Default::default()
        },
        BrokerConfig {
            native_data_dir: Some(dir.path().join("new")),
            create_native_root: true,
            ..Default::default()
        },
    ] {
        let error = BrokerRuntime::new(cfg)
            .err()
            .expect("must reject native flags");
        assert!(error.to_string().contains("native-codecs"), "{error}");
    }
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}
