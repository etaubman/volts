use volts_shm::{select_transport, TransportMode};

#[test]
fn transport_selection_honors_platform_and_fallback_policy() {
    let fallback = select_transport(false);
    if std::env::var("VOLTS_FORCE_SHM_ONLY").is_ok() {
        assert!(matches!(fallback, TransportMode::TcpFallback));
    } else {
        assert!(matches!(fallback, TransportMode::WebSocketFallback));
    }
    if cfg!(target_os = "linux") {
        assert!(matches!(
            select_transport(true),
            TransportMode::SharedMemory
        ));
    } else {
        assert_eq!(
            std::mem::discriminant(&select_transport(true)),
            std::mem::discriminant(&fallback)
        );
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::fs::OpenOptions;
    use std::os::fd::IntoRawFd;
    use std::os::unix::fs::FileExt;
    use volts_shm::{ring::MAX_FRAME, RingError, ShmRing};

    fn peer_handle(ring: &ShmRing) -> std::fs::File {
        // Each ring takes ownership of its descriptor. Open a separate handle for the peer.
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(format!("/proc/self/fd/{}", ring.fd()))
            .unwrap()
    }

    #[test]
    fn independent_mappings_preserve_fifo_across_wrap_and_close() {
        let mut producer = ShmRing::create(2).unwrap();
        let mut consumer = ShmRing::from_fd(peer_handle(&producer).into_raw_fd(), 2).unwrap();
        let generation = consumer.generation();
        assert_eq!(consumer.pop(generation), Err(RingError::Empty));
        let max_payload = vec![0xff; MAX_FRAME];
        assert_eq!(producer.push(generation, &max_payload), Ok(1));
        assert_eq!(producer.push(generation, b"second"), Ok(2));
        assert_eq!(
            producer.push(generation, b"full"),
            Err(RingError::Saturated)
        );
        let first = consumer.pop(generation).unwrap();
        assert_eq!(producer.push(generation, b""), Ok(3));
        drop(producer);
        assert_eq!(consumer.pop(generation).unwrap(), b"second");
        assert_eq!(consumer.pop(generation).unwrap(), b"");
        assert_eq!(consumer.pop(generation), Err(RingError::Empty));
        assert_eq!(first, max_payload);
    }

    #[test]
    fn restarting_fences_both_old_cursors_without_losing_new_frames() {
        let mut writer = ShmRing::create(1).unwrap();
        let mut reader = ShmRing::from_fd(peer_handle(&writer).into_raw_fd(), 1).unwrap();
        let old = writer.generation();
        writer.push(old, b"discard").unwrap();
        writer.bump_generation();
        let current = reader.generation();
        assert_eq!(current, old + 1);
        assert_eq!(reader.pop(current), Err(RingError::Empty));
        assert_eq!(writer.push(old, b"stale"), Err(RingError::StaleGeneration));
        assert_eq!(writer.push(current, b"new"), Ok(1));
        assert_eq!(reader.pop(old), Err(RingError::StaleGeneration));
        assert_eq!(reader.pop(current).unwrap(), b"new");
    }

    #[test]
    fn malformed_length_does_not_advance_the_reader() {
        let mut ring = ShmRing::create(1).unwrap();
        let generation = ring.generation();
        let peer = peer_handle(&ring);
        assert_eq!(
            ring.push(generation, &[0; MAX_FRAME + 1]),
            Err(RingError::InvalidLength)
        );
        assert_eq!(ring.push(generation, b"data"), Ok(1));
        // The first slot follows the two 64-byte cache lines reserved for the header.
        peer.write_all_at(&u32::MAX.to_le_bytes(), 128).unwrap();
        assert_eq!(ring.pop(generation), Err(RingError::InvalidLength));
        peer.write_all_at(&4_u32.to_le_bytes(), 128).unwrap();
        assert_eq!(ring.pop(generation).unwrap(), b"data");
    }
}
