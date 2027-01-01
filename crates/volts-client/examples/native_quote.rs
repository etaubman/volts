//! Used by scripts/test-native-clients.sh with the durable ACME and memory AAPL examples.
use serde_json::json;
use volts_client::native::{Change, Error, Event, FixedLayout, Floor, Profile, Session, Start};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [url, protocol, fingerprint, operation, initial] = args.as_slice() else {
        return Err(
            "usage: native_quote URL SBE|PROTOBUF|FIXED|AAPL FINGERPRINT publish|subscribe OFFSET"
                .into(),
        );
    };
    let aapl = protocol == "AAPL";
    let fixed = aapl || protocol == "FIXED";
    let (profile, body): (_, &[u8]) = match protocol.as_str() {
        "AAPL" => (
            Profile::Sbe,
            include_bytes!("../../../spec/sbe/v1/provisional/quote.sbe"),
        ),
        "FIXED" | "SBE" => (
            Profile::Sbe,
            include_bytes!("../../../spec/sbe/v1/quote.sbe"),
        ),
        "PROTOBUF" => (
            Profile::Protobuf,
            include_bytes!("../../../spec/sbe/v1/quote.pb"),
        ),
        _ => return Err("unsupported profile".into()),
    };
    let initial: u64 = initial.parse()?;
    let key = if aapl { "AAPL" } else { "ACME" };
    let floor = if aapl { Floor::Applied } else { Floor::Durable };
    let mut session = if fixed {
        let (topic, sidecar) = if aapl {
            (
                "md.quotes",
                include_str!("../../../spec/sbe/v1/aapl.layout.json"),
            )
        } else {
            (
                "quotes",
                include_str!("../../../spec/sbe/v1/quote-durable.layout.json"),
            )
        };
        let layout: serde_json::Value = serde_json::from_str(sidecar)?;
        let field = |name: &str| u16::try_from(layout[name].as_u64().unwrap()).unwrap();
        Session::fixed_sbe(
            url,
            topic,
            1,
            fingerprint,
            FixedLayout {
                manifest_hash: layout["manifestHash"].as_str().unwrap().to_owned(),
                schema_id: field("schemaId"),
                template_id: field("templateId"),
                version: field("layoutVersion"),
                block_length: field("blockLength"),
            },
        )
    } else {
        Session::new(url, profile, "quotes", 1, fingerprint)
    };
    if let Ok(token) = std::env::var("VOLTS_TEST_TOKEN") {
        session = session.token(token);
    }
    let filter = if aapl {
        json!({"field":"bid","op":"eq","value":"100.250000"})
    } else {
        json!({"field":"status","op":"eq","value":"OPEN"})
    };
    if operation == "publish" {
        let producer = format!("rust-{protocol}");
        let mut publisher = session.publisher(floor).await?;
        let mut outside = body.to_vec();
        if aapl {
            outside[16..24].copy_from_slice(&100_240_000i64.to_le_bytes());
        } else {
            // The ACME quote vectors encode status as their final byte.
            *outside.last_mut().unwrap() = 2;
        }
        for (i, bytes) in [body, &outside, body, &[]].into_iter().enumerate() {
            let seq = i as u64 + 1;
            let ack = publisher
                .publish(key, bytes, (&producer, seq), None)
                .await?;
            assert_eq!(ack.offset, initial + seq);
            assert_eq!(ack.version, ack.offset);
            assert!(!ack.duplicate);
            if seq == 1 {
                drop(publisher);
                publisher = session.publisher(floor).await?;
                let retry = publisher
                    .publish(key, bytes, (&producer, seq), None)
                    .await?;
                assert!(retry.duplicate);
                assert_eq!(retry.offset, ack.offset);
                let conflict = publisher
                    .publish(key, &outside, (&producer, seq), None)
                    .await;
                assert_eq!(conflict, Err(Error::Rejected("SEQUENCE_CONFLICT".into())));
                let mut snap = session.subscriber(Start::Snapshot, Some(&filter)).await?;
                assert_eq!(snap.receive().await?, Event::Begin { cut: ack.offset });
                assert_eq!(
                    snap.receive().await?,
                    Event::Row {
                        offset: ack.offset,
                        version: ack.version,
                        dseq: 1,
                        change: Change::Snapshot,
                        key: key.into(),
                        payload: body.to_vec()
                    }
                );
                assert_eq!(snap.receive().await?, Event::End { cut: ack.offset });
            }
        }
    } else if operation == "subscribe" {
        let mut sub = session.subscriber(Start::Snapshot, Some(&filter)).await?;
        assert_eq!(sub.receive().await?, Event::Begin { cut: initial });
        assert_eq!(sub.receive().await?, Event::End { cut: initial });
        println!("READY");
        let changes = [
            Change::Upsert,
            Change::FilterExit,
            Change::Upsert,
            Change::Delete,
        ];
        for (i, change) in changes.into_iter().enumerate() {
            let offset = initial + i as u64 + 1;
            assert_eq!(
                sub.receive().await?,
                Event::Row {
                    offset,
                    version: offset,
                    dseq: i as u64 + 1,
                    change,
                    key: key.into(),
                    payload: if change == Change::Upsert {
                        body.to_vec()
                    } else {
                        vec![]
                    }
                }
            );
            if fixed && i != 0 {
                assert_eq!(sub.fixed_metadata().unwrap().previous_version, offset - 1);
            }
        }
        drop(sub);
        // Recover just before the filter exit using the last applied offset.
        let mut replay = session
            .subscriber(Start::After(initial + 1), Some(&filter))
            .await?;
        assert_eq!(replay.receive().await?, Event::Begin { cut: initial + 4 });
        for expected in changes.into_iter().skip(1) {
            let Event::Row { change, .. } = replay.receive().await? else {
                panic!("missing replay row")
            };
            assert_eq!(change, expected);
        }
        assert_eq!(replay.receive().await?, Event::End { cut: initial + 4 });
    } else {
        return Err("unsupported operation".into());
    }
    println!("Rust {protocol} {operation} passed");
    Ok(())
}
