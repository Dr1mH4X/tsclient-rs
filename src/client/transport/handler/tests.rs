//! Unit tests for UDP packet framing, fragmentation, reassembly, resend, and traffic tracking.

use super::super::packet::PacketFlags;
use super::outbound::*;
use super::receive::*;
use super::resend::*;
use super::*;

const MAX_CHUNK: usize = MAX_OUT_PACKET_SIZE - HEADER_SIZE - TAG_SIZE;

#[test]
fn oversized_command_is_split_within_the_packet_limit() {
    let plan = plan_fragments(PacketType::Command, 2000, MAX_CHUNK);
    assert!(plan.len() > 1);
    assert!(plan.iter().all(|(_, len, _)| *len <= MAX_CHUNK));
    assert_eq!(plan.iter().map(|(_, len, _)| len).sum::<usize>(), 2000);
    assert_eq!(plan[0].0, 0);
    assert!(plan.iter().all(|(offset, len, _)| offset + len <= 2000));
}

#[test]
fn only_the_first_and_last_fragment_carry_the_fragmented_flag() {
    let plan = plan_fragments(PacketType::Command, 2000, MAX_CHUNK);
    let flags: Vec<bool> = plan.iter().map(|(_, _, fragmented)| *fragmented).collect();
    assert_eq!(flags, vec![true, false, false, false, true]);
}

#[test]
fn payload_within_one_packet_is_not_fragmented() {
    assert_eq!(
        plan_fragments(PacketType::Command, MAX_CHUNK, MAX_CHUNK),
        vec![(0, MAX_CHUNK, false)]
    );
}

#[test]
fn voice_is_never_fragmented() {
    assert_eq!(
        plan_fragments(PacketType::Voice, MAX_CHUNK * 4, MAX_CHUNK),
        vec![(0, MAX_CHUNK * 4, false)]
    );
}

#[test]
fn handler_records_received_traffic_and_pong_rtt() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(None));

    let sent_at = Instant::now() - Duration::from_millis(25);
    {
        let mut core = handler.core.lock();
        core.pings_sent.push_back((7, sent_at));

        // Unencrypted S2C Pong packet acknowledging ping id 7.
        let mut raw = vec![0u8; TAG_SIZE + 3 + 2];
        raw[..TAG_SIZE].copy_from_slice(core.crypt.fake_signature());
        raw[TAG_SIZE..TAG_SIZE + 2].copy_from_slice(&0u16.to_be_bytes());
        raw[TAG_SIZE + 2] = (PacketType::Pong as u8) | PacketFlags::Unencrypted;
        raw[TAG_SIZE + 3..TAG_SIZE + 5].copy_from_slice(&7u16.to_be_bytes());

        handle_raw_packet(&mut core, &raw, Instant::now(), &on_packet);
    }

    let snap = handler.traffic_snapshot();
    assert_eq!(snap.received.keepalive.packets, 1);
    assert_eq!(snap.received.keepalive.bytes, (TAG_SIZE + 3 + 2) as u64);

    let rt = handler.round_trip().expect("rtt recorded");
    assert!(rt.mean_ms >= 25.0);
    assert_eq!(rt.deviation_ms, 0.0);
}

#[test]
fn handler_records_sent_datagrams_by_class() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));

    {
        let mut core = handler.core.lock();
        let cmd = core
            .build_and_track_packet(PacketType::Command, b"ping".to_vec(), 0, true)
            .unwrap();
        core.record_sent_datagram(&cmd);

        let ping = core
            .build_and_track_packet(PacketType::Ping, vec![], PacketFlags::Unencrypted, false)
            .unwrap();
        core.record_sent_datagram(&ping);
    }

    let snap = handler.traffic_snapshot();
    assert_eq!(snap.sent.control.packets, 1);
    assert!(snap.sent.control.bytes > 0);
    assert_eq!(snap.sent.keepalive.packets, 1);
    assert_eq!(snap.sent.keepalive.bytes, (TAG_SIZE + HEADER_SIZE) as u64);
}

#[test]
fn handler_isolates_sequences_and_tracks_control_retransmits() {
    let mut server_crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(None));

    let send_unencrypted = |core: &mut HandlerCore, p_type: PacketType, id: u16, data: &[u8]| {
        let mut raw = vec![0u8; TAG_SIZE + 3 + data.len()];
        raw[..TAG_SIZE].copy_from_slice(core.crypt.fake_signature());
        raw[TAG_SIZE..TAG_SIZE + 2].copy_from_slice(&id.to_be_bytes());
        raw[TAG_SIZE + 2] = (p_type as u8) | PacketFlags::Unencrypted;
        raw[TAG_SIZE + 3..].copy_from_slice(data);
        handle_raw_packet(core, &raw, Instant::now(), &on_packet);
    };
    let mut send_encrypted_cmd =
        |core: &mut HandlerCore, p_type: PacketType, id: u16, data: &[u8]| {
            let raw = build_encrypted_s2c_packet(&mut server_crypt, p_type, id, 0, data);
            handle_raw_packet(core, &raw, Instant::now(), &on_packet);
        };

    {
        let mut core = handler.core.lock();
        core.started_at = Instant::now() - Duration::from_secs(5);
        // Interleave Voice & VoiceWhisper with completely unrelated ids (no loss).
        send_unencrypted(&mut core, PacketType::Voice, 10, b"v0");
        send_unencrypted(&mut core, PacketType::VoiceWhisper, 200, b"w0");
        send_unencrypted(&mut core, PacketType::Voice, 11, b"v1");
        send_unencrypted(&mut core, PacketType::VoiceWhisper, 201, b"w1");

        // Command gap (id=1 missed) + CommandLow unrelated id=90.
        send_encrypted_cmd(&mut core, PacketType::Command, 0, b"c0");
        send_encrypted_cmd(&mut core, PacketType::CommandLow, 90, b"l0");
        send_encrypted_cmd(&mut core, PacketType::Command, 2, b"c2");

        // Advance elapsed clock by forcing started_at back 100ms, then deliver RTO retransmit of Command id=1.
        core.started_at -= Duration::from_millis(100);
        send_encrypted_cmd(&mut core, PacketType::Command, 1, b"c1");
        // Duplicate of Command id=1 must not double-count.
        core.started_at -= Duration::from_millis(100);
        send_encrypted_cmd(&mut core, PacketType::Command, 1, b"c1");
    }

    let loss = handler.packet_loss().expect("packet loss tracked");
    assert_eq!(loss.speech, 0.0);
    // Control: Command(0,1,2) + CommandLow(90) = 4 expected, 1 lost.
    assert!((loss.control - 0.25).abs() < 1e-9);
    assert!((loss.total - 0.125).abs() < 1e-9);
}

#[test]
fn send_voice_packet_wraps_u16_without_overflow_and_increments_generation() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let (tx, mut rx) = mpsc::unbounded_channel();
    *handler.send_tx.lock() = Some(tx);

    {
        let mut core = handler.core.lock();
        core.client_id = 0x1234;
        core.packet_counter[PacketType::Voice as usize] = 65534;
    }

    for expected_id in [65534u16, 65535u16, 0u16] {
        handler.send_voice_packet(vec![0xaa, 0xbb], 5).unwrap();
        let datagram = rx.try_recv().expect("voice datagram queued");
        let header_id = u16::from_be_bytes([datagram[TAG_SIZE], datagram[TAG_SIZE + 1]]);
        let payload_id = u16::from_be_bytes([
            datagram[TAG_SIZE + HEADER_SIZE],
            datagram[TAG_SIZE + HEADER_SIZE + 1],
        ]);
        assert_eq!(header_id, expected_id);
        assert_eq!(payload_id, expected_id);
        assert_eq!(datagram[TAG_SIZE + HEADER_SIZE + 2], 5);
    }

    let core = handler.core.lock();
    assert_eq!(core.packet_counter[PacketType::Voice as usize], 1);
    assert_eq!(core.generation_counter[PacketType::Voice as usize], 1);
}

#[test]
fn send_voice_packet_without_send_tx_does_not_consume_counter() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));

    assert!(matches!(
        handler.send_voice_packet(vec![1, 2, 3], 4),
        Err(Error::NotConnected(_))
    ));

    let core = handler.core.lock();
    assert_eq!(core.packet_counter[PacketType::Voice as usize], 0);
    assert_eq!(core.generation_counter[PacketType::Voice as usize], 0);
}

#[test]
fn send_voice_packet_enforces_484_byte_limit_without_consuming_voice_id() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let (tx, mut rx) = mpsc::unbounded_channel();
    *handler.send_tx.lock() = Some(tx);

    // 484-byte frame fits in a 500-byte datagram.
    handler
        .send_voice_packet(vec![0x11; MAX_VOICE_FRAME_SIZE], 5)
        .unwrap();
    let max_datagram = rx.try_recv().expect("484B voice datagram");
    assert_eq!(max_datagram.len(), MAX_OUT_PACKET_SIZE);

    // 485-byte frame is rejected without advancing the voice packet id.
    let err = handler
        .send_voice_packet(vec![0x22; MAX_VOICE_FRAME_SIZE + 1], 5)
        .expect_err("oversize voice frame must fail");
    assert!(matches!(
        err,
        Error::VoiceFrameTooLarge {
            size: 485,
            max_size: 484
        }
    ));
    assert!(rx.try_recv().is_err());

    // Next valid frame gets id 1 (not 2), and 0-byte end-of-speech frame is accepted.
    handler.send_voice_packet(vec![], 5).unwrap();
    let tail = rx.try_recv().expect("empty tail frame");
    let tail_id = u16::from_be_bytes([tail[TAG_SIZE], tail[TAG_SIZE + 1]]);
    assert_eq!(tail_id, 1);
}

fn build_encrypted_s2c_packet_with_flags(
    crypt: &mut Crypt,
    p_type: PacketType,
    flags: u8,
    id: u16,
    generation: u32,
    payload: &[u8],
    dummy: bool,
) -> Vec<u8> {
    let mut header = [0u8; 3];
    header[..2].copy_from_slice(&id.to_be_bytes());
    header[2] = (p_type as u8) | flags;
    let (key, nonce) = crypt
        .get_key_nonce(true, id, generation, p_type as u8, dummy)
        .expect("key nonce");
    let eax = crate::client::crypto::EAX::new(&key).expect("eax");
    let (ciphertext, tag) = eax.encrypt(&nonce, &header, payload);

    let mut raw = Vec::with_capacity(TAG_SIZE + 3 + ciphertext.len());
    raw.extend_from_slice(&tag[..TAG_SIZE]);
    raw.extend_from_slice(&header);
    raw.extend_from_slice(&ciphertext);
    raw
}

fn build_encrypted_s2c_packet(
    crypt: &mut Crypt,
    p_type: PacketType,
    id: u16,
    generation: u32,
    payload: &[u8],
) -> Vec<u8> {
    build_encrypted_s2c_packet_with_flags(crypt, p_type, 0, id, generation, payload, false)
}

fn crypt_with_session_secret() -> Crypt {
    let mut crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    crypt
        .set_shared_secret(&[1u8; 10], &[2u8; 10], &[3u8; 20])
        .unwrap();
    crypt
}

#[test]
fn encrypted_voice_and_whisper_decrypt_across_u16_wrap() {
    let mut server_crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let delivered = Arc::new(Mutex::new(Vec::<(u8, u16, u32, Vec<u8>)>::new()));
    let delivered_cb = Arc::clone(&delivered);
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(Some(Box::new(move |p| {
        delivered_cb
            .lock()
            .push((p.type_flagged & 0x0f, p.id, p.generation_id, p.data));
    }))));

    let payload = [0u8, 1, 0, 2, 4, 0xaa];
    let frames = [
        (PacketType::Voice, 65535, 0),
        (PacketType::Voice, 0, 1),
        (PacketType::Voice, 32768, 1),
        (PacketType::Voice, 65535, 1),
        (PacketType::Voice, 0, 2),
        (PacketType::VoiceWhisper, 7, 0),
        (PacketType::VoiceWhisper, 65535, 0),
        (PacketType::VoiceWhisper, 0, 1),
    ];

    {
        let mut core = handler.core.lock();
        for (p_type, id, generation) in frames {
            let raw =
                build_encrypted_s2c_packet(&mut server_crypt, p_type, id, generation, &payload);
            handle_raw_packet(&mut core, &raw, Instant::now(), &on_packet);
        }
    }

    let got: Vec<(u8, u16, u32)> = delivered
        .lock()
        .iter()
        .map(|(t, id, generation, _)| (*t, *id, *generation))
        .collect();
    assert_eq!(
        got,
        vec![
            (0, 65535, 0),
            (0, 0, 1),
            (0, 32768, 1),
            (0, 65535, 1),
            (0, 0, 2),
            (1, 7, 0),
            (1, 65535, 0),
            (1, 0, 1),
        ]
    );
}

#[test]
fn encrypted_voice_handles_loss_late_packets_and_rejects_wrong_generation() {
    let mut server_crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let delivered = Arc::new(Mutex::new(Vec::<(u16, u32)>::new()));
    let delivered_cb = Arc::clone(&delivered);
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(Some(Box::new(move |p| {
        delivered_cb.lock().push((p.id, p.generation_id));
    }))));

    let payload = [0u8, 1, 0, 2, 4, 0xaa];
    let mut deliver = |core: &mut HandlerCore, id: u16, generation: u32| {
        let raw = build_encrypted_s2c_packet(
            &mut server_crypt,
            PacketType::Voice,
            id,
            generation,
            &payload,
        );
        handle_raw_packet(core, &raw, Instant::now(), &on_packet);
    };

    {
        let mut core = handler.core.lock();
        deliver(&mut core, 64000, 0);
        deliver(&mut core, 464, 1);
        // Wrong-generation packet at id=465 with gen=0 must be rejected.
        deliver(&mut core, 465, 0);
        // Late packet from gen 0 before the wrap still decrypts without corrupting gen 1.
        deliver(&mut core, 65530, 0);
        deliver(&mut core, 465, 1);
    }

    assert_eq!(
        *delivered.lock(),
        vec![(64000, 0), (464, 1), (65530, 0), (465, 1)]
    );
}

#[test]
fn handle_raw_packet_preserves_received_at_on_packet() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let received = Arc::new(Mutex::new(Vec::new()));
    let received_cb = Arc::clone(&received);
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(Some(Box::new(move |p| {
        received_cb.lock().push(p.received_at);
    }))));

    let expected_at = Instant::now() - Duration::from_millis(42);
    {
        let mut core = handler.core.lock();
        let mut raw = vec![0u8; TAG_SIZE + 3 + 5];
        raw[..TAG_SIZE].copy_from_slice(core.crypt.fake_signature());
        raw[TAG_SIZE..TAG_SIZE + 2].copy_from_slice(&1u16.to_be_bytes());
        raw[TAG_SIZE + 2] = (PacketType::Voice as u8) | PacketFlags::Unencrypted;
        raw[TAG_SIZE + 3..].copy_from_slice(&[0, 1, 0, 2, 4]);
        handle_raw_packet(&mut core, &raw, expected_at, &on_packet);
    }

    assert_eq!(*received.lock(), vec![expected_at]);
}

#[test]
fn init1_resend_survives_incoming_init1_until_final_ack_and_drops_after_init() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let delivered = Arc::new(Mutex::new(Vec::<u8>::new()));
    let delivered_cb = Arc::clone(&delivered);
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(Some(Box::new(move |p| {
        delivered_cb.lock().push(p.type_flagged & 0x0f);
    }))));
    let on_close: Arc<Mutex<Option<OnClose>>> = Arc::new(Mutex::new(None));

    let mut raw_init1 = Vec::with_capacity(TAG_SIZE + 3 + 21);
    raw_init1.extend_from_slice(b"TS3INIT1");
    raw_init1.extend_from_slice(&101u16.to_be_bytes());
    raw_init1.push(PacketType::Init1 as u8);
    raw_init1.extend_from_slice(&[0x55u8; 21]);

    {
        let mut core = handler.core.lock();
        let first = core
            .build_and_track_packet(PacketType::Init1, vec![0xaa, 0xbb], 0, true)
            .unwrap();
        assert!(core.init_packet_check.is_some());

        // Incoming Init1 does not clear init_packet_check.
        handle_raw_packet(&mut core, &raw_init1, Instant::now(), &on_packet);
        assert!(core.init_packet_check.is_some());
        assert_eq!(*delivered.lock(), vec![PacketType::Init1 as u8]);

        let future = Instant::now() + Duration::from_millis(RESEND_BASE_INTERVAL_MS + 50);
        check_resends_sync(&mut core, future, &on_close);
        assert_eq!(core.pending_sends, vec![first]);
        core.pending_sends.clear();
    }

    // Only received_final_init_ack clears init_packet_check and stops resends.
    handler.received_final_init_ack();
    {
        let mut core = handler.core.lock();
        assert!(core.init_packet_check.is_none());
        let future = Instant::now() + Duration::from_millis(RESEND_BASE_INTERVAL_MS * 4);
        check_resends_sync(&mut core, future, &on_close);
        assert!(core.pending_sends.is_empty());

        // After crypto_init_complete == true, incoming Init1 is dropped before on_packet.
        core.crypt
            .set_shared_secret(&[1u8; 10], &[2u8; 10], &[3u8; 20])
            .unwrap();
        handle_raw_packet(&mut core, &raw_init1, Instant::now(), &on_packet);
        assert_eq!(delivered.lock().len(), 1);
    }
}

#[test]
fn clientek_resends_with_dummy_key_even_after_crypto_init_completes() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let on_close: Arc<Mutex<Option<OnClose>>> = Arc::new(Mutex::new(None));
    let payload = b"clientek ek=x proof=y";

    let first_datagram = {
        let mut core = handler.core.lock();
        let flags = apply_protocol_flags(PacketType::Command, 0);
        core.build_and_track_packet(PacketType::Command, payload.to_vec(), flags, true)
            .unwrap()
    };

    // crypto_init2 completes right after clientek is sent.
    {
        let mut core = handler.core.lock();
        core.crypt
            .set_shared_secret(&[4u8; 10], &[5u8; 20], &[6u8; 30])
            .unwrap();
        let future = Instant::now() + Duration::from_millis(RESEND_BASE_INTERVAL_MS + 50);
        check_resends_sync(&mut core, future, &on_close);
        assert_eq!(core.pending_sends.len(), 1);
        let resent = core.pending_sends.pop().unwrap();
        assert_eq!(resent, first_datagram);

        // Decrypt the resent C2S datagram using the dummy key (from_server=false).
        let tag = &resent[..TAG_SIZE];
        let header = &resent[TAG_SIZE..TAG_SIZE + HEADER_SIZE];
        let ciphertext = &resent[TAG_SIZE + HEADER_SIZE..];
        let p_id = u16::from_be_bytes([header[0], header[1]]);
        let p_type = header[4] & 0x0f;

        let (dummy_key, dummy_nonce) = core
            .crypt
            .get_key_nonce(false, p_id, 0, p_type, true)
            .unwrap();
        let decrypted = crate::client::crypto::EAX::new(&dummy_key)
            .unwrap()
            .decrypt(&dummy_nonce, header, ciphertext, tag)
            .expect("resent clientek must decrypt with dummy key");
        assert_eq!(decrypted, payload);

        // Session key must fail to decrypt the resent clientek.
        let (sess_key, sess_nonce) = core
            .crypt
            .get_key_nonce(false, p_id, 0, p_type, false)
            .unwrap();
        assert!(
            crate::client::crypto::EAX::new(&sess_key)
                .unwrap()
                .decrypt(&sess_nonce, header, ciphertext, tag)
                .is_err()
        );
    }
}

#[test]
fn drops_invalid_packet_type_bytes_oversized_datagrams_and_unencrypted_commands() {
    let mut server_crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let delivered = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let delivered_cb = Arc::clone(&delivered);
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(Some(Box::new(move |p| {
        delivered_cb.lock().push(p.data);
    }))));

    {
        let mut core = handler.core.lock();
        let before_last_msg = core.last_message_received;
        let later = before_last_msg + Duration::from_secs(1);

        // 1. Invalid packet type nibbles 9..=15 must be safely dropped (no UB, no delivery).
        for nibble in 9u8..=15 {
            let mut raw = vec![0u8; TAG_SIZE + 3 + 8];
            raw[..TAG_SIZE].copy_from_slice(core.crypt.fake_signature());
            raw[TAG_SIZE + 2] = PacketFlags::Unencrypted | nibble;
            handle_raw_packet(&mut core, &raw, later, &on_packet);
        }

        // 2. Oversized datagram (> MAX_DATAGRAM_SIZE) must be dropped.
        let oversized = vec![0u8; MAX_DATAGRAM_SIZE + 1];
        handle_raw_packet(&mut core, &oversized, later, &on_packet);

        // 3. Unencrypted Command and CommandLow (even with valid fake_signature) must be dropped.
        for cmd_type in [PacketType::Command, PacketType::CommandLow] {
            let mut raw = vec![0u8; TAG_SIZE + 3 + 10];
            raw[..TAG_SIZE].copy_from_slice(core.crypt.fake_signature());
            raw[TAG_SIZE + 2] = (cmd_type as u8) | PacketFlags::Unencrypted;
            raw[TAG_SIZE + 3..].copy_from_slice(b"forged_cmd");
            handle_raw_packet(&mut core, &raw, later, &on_packet);
        }

        // 4. Dummy-keyed Command after crypto_init_complete must be dropped.
        let dummy_cmd = build_encrypted_s2c_packet_with_flags(
            &mut server_crypt,
            PacketType::Command,
            PacketFlags::NewProtocol,
            0,
            0,
            b"dummy_forged",
            true,
        );
        handle_raw_packet(&mut core, &dummy_cmd, later, &on_packet);

        // None of the dropped packets may advance last_message_received or send ACKs.
        assert_eq!(core.last_message_received, before_last_msg);
        assert!(core.pending_sends.is_empty());
    }

    assert!(delivered.lock().is_empty());
}

#[test]
fn dummy_keyed_ack_is_only_accepted_for_tracked_dummy_command_id() {
    let mut server_crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(None));

    let clientek_id = {
        let mut core = handler.core.lock();
        core.packet_counter[PacketType::Command as usize] = 1;
        let raw = core
            .build_and_track_packet(
                PacketType::Command,
                b"clientek ek=x proof=y".to_vec(),
                0,
                true,
            )
            .expect("build clientek");
        u16::from_be_bytes([raw[TAG_SIZE], raw[TAG_SIZE + 1]])
    };
    assert_eq!(clientek_id, 1);

    // Complete crypto init on both sides.
    server_crypt
        .set_shared_secret(&[4u8; 10], &[5u8; 20], &[6u8; 30])
        .unwrap();
    {
        let mut core = handler.core.lock();
        core.crypt
            .set_shared_secret(&[4u8; 10], &[5u8; 20], &[6u8; 30])
            .unwrap();

        // Unrelated dummy-keyed Ack (for id=99) must be ignored.
        let wrong_ack = build_encrypted_s2c_packet_with_flags(
            &mut server_crypt,
            PacketType::Ack,
            0,
            0,
            0,
            &99u16.to_be_bytes(),
            true,
        );
        handle_raw_packet(&mut core, &wrong_ack, Instant::now(), &on_packet);
        assert!(core.dummy_command_ids.contains(&clientek_id));

        // Dummy-keyed Ack for clientek_id must be accepted and clear ack_manager & dummy_command_ids.
        let clientek_ack = build_encrypted_s2c_packet_with_flags(
            &mut server_crypt,
            PacketType::Ack,
            0,
            1,
            0,
            &clientek_id.to_be_bytes(),
            true,
        );
        handle_raw_packet(&mut core, &clientek_ack, Instant::now(), &on_packet);
        assert!(!core.dummy_command_ids.contains(&clientek_id));
        let key = ((PacketType::Command as i64) << 16) | clientek_id as i64;
        assert!(!core.ack_manager.contains_key(&key));
    }
}

#[test]
fn oversize_fragmented_command_is_dropped_whole_and_stream_stays_in_step() {
    let mut server_crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let delivered = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let delivered_cb = Arc::clone(&delivered);
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(Some(Box::new(move |p| {
        delivered_cb.lock().push(p.data);
    }))));

    let chunk = vec![0x61u8; 3_900];
    let count: u16 = 300; // 1.17 MiB > MAX_REASSEMBLED_SIZE (1 MiB)
    {
        let mut core = handler.core.lock();
        for i in 0..count {
            let flags = if i == 0 || i == count - 1 {
                PacketFlags::Fragmented
            } else {
                0
            };
            let raw = build_encrypted_s2c_packet_with_flags(
                &mut server_crypt,
                PacketType::Command,
                flags,
                i,
                0,
                &chunk,
                false,
            );
            handle_raw_packet(&mut core, &raw, Instant::now(), &on_packet);
        }

        // A normal command right after must arrive intact.
        let follow = build_encrypted_s2c_packet_with_flags(
            &mut server_crypt,
            PacketType::Command,
            0,
            count,
            0,
            b"AB",
            false,
        );
        handle_raw_packet(&mut core, &follow, Instant::now(), &on_packet);
        assert_eq!(core.queued_bytes, 0);
    }

    let got = delivered.lock();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0], b"AB");
}

#[test]
fn receive_queue_caps_buffered_bytes_but_still_accepts_needed_drain_packet() {
    let mut server_crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let delivered = Arc::new(Mutex::new(Vec::<u16>::new()));
    let delivered_cb = Arc::clone(&delivered);
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(Some(Box::new(move |p| {
        delivered_cb.lock().push(p.id);
    }))));

    let payload = vec![0x61u8; MAX_DATAGRAM_SIZE - 64]; // 4032 bytes
    {
        let mut core = handler.core.lock();
        // Hold id=0 back and flood ids 1..300 (> 1 MiB).
        for id in 1u16..=300 {
            let raw = build_encrypted_s2c_packet_with_flags(
                &mut server_crypt,
                PacketType::Command,
                0,
                id,
                0,
                &payload,
                false,
            );
            handle_raw_packet(&mut core, &raw, Instant::now(), &on_packet);
        }
        assert!(core.queued_bytes <= MAX_QUEUED_BYTES);
        let taken = core.command_queue.len();
        assert!(taken * payload.len() <= MAX_QUEUED_BYTES);
        assert!((taken + 1) * payload.len() > MAX_QUEUED_BYTES);

        // Packet id=0 (the needed drain packet) MUST still be accepted even at the byte cap.
        let drain = build_encrypted_s2c_packet_with_flags(
            &mut server_crypt,
            PacketType::Command,
            0,
            0,
            0,
            &payload,
            false,
        );
        handle_raw_packet(&mut core, &drain, Instant::now(), &on_packet);
        assert_eq!(core.queued_bytes, 0);
        assert_eq!(delivered.lock().len(), taken + 1);
    }
}

#[test]
fn send_whisper_packet_frames_clients_channels_and_rejects_limits_without_consuming_id() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    handler.set_client_id(0x1234);

    // Disconnected handler returns NotConnected and leaves counter at 0.
    assert!(matches!(
        handler.send_whisper_packet(&[0xaa], &[7], 5, &[]),
        Err(Error::NotConnected(_))
    ));
    assert_eq!(
        handler.core.lock().packet_counter[PacketType::VoiceWhisper as usize],
        0
    );

    let (tx, mut rx) = mpsc::unbounded_channel();
    *handler.send_tx.lock() = Some(tx);

    // 1. Client-only direct whisper: VoiceWhisper | Unencrypted, 0 channels, 2 clients.
    handler
        .send_whisper_packet(&[0xaa, 0xbb, 0xcc], &[0x0102, 0x0304], 5, &[])
        .unwrap();
    let d0 = rx.try_recv().expect("direct whisper datagram");
    let header0 = &d0[TAG_SIZE..TAG_SIZE + HEADER_SIZE];
    let payload0 = &d0[TAG_SIZE + HEADER_SIZE..];
    assert_eq!(
        header0[HEADER_SIZE - 1],
        (PacketType::VoiceWhisper as u8) | PacketFlags::Unencrypted
    );
    assert_eq!(u16::from_be_bytes([header0[2], header0[3]]), 0x1234);
    assert_eq!(
        payload0,
        &[
            0, 0, // voice id 0
            5, // codec
            0, // 0 channels
            2, // 2 clients
            0x01, 0x02, 0x03, 0x04, // client ids u16 BE
            0xaa, 0xbb, 0xcc,
        ]
    );

    // 2. Channels + clients together: u64 BE channel IDs precede u16 BE client IDs; NewProtocol unset.
    handler
        .send_whisper_packet(&[0xaa], &[0x0102], 5, &[0x1122_3344_5566_7788, 9])
        .unwrap();
    let d1 = rx.try_recv().expect("channel+client whisper datagram");
    assert_eq!(
        d1[TAG_SIZE + HEADER_SIZE - 1],
        (PacketType::VoiceWhisper as u8) | PacketFlags::Unencrypted
    );
    assert_eq!(
        &d1[TAG_SIZE + HEADER_SIZE..],
        &[
            0, 1, // voice id 1
            5, // codec
            2, // 2 channels
            1, // 1 client
            0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, // channel 0
            0, 0, 0, 0, 0, 0, 0, 9, // channel 1
            0x01, 0x02, // client 0
            0xaa,
        ]
    );

    // 3. Channels alone (including 600-byte OpusMusic frame, which TS3/TS6 allows on whispers).
    handler
        .send_whisper_packet(&[0x5a; 600], &[], 5, &[3])
        .unwrap();
    let d2 = rx.try_recv().expect("channel-only 600B whisper");
    assert_eq!(
        u16::from_be_bytes([d2[TAG_SIZE + HEADER_SIZE], d2[TAG_SIZE + HEADER_SIZE + 1]]),
        2
    );

    // 4. Rejections must NOT emit datagrams or consume a voice whisper packet ID.
    assert!(handler.send_whisper_packet(&[1], &[], 5, &[]).is_err());
    let too_many_clients: Vec<i32> = (1..=33).collect();
    assert!(
        handler
            .send_whisper_packet(&[1], &too_many_clients, 5, &[])
            .is_err()
    );
    let too_many_channels: Vec<u64> = (1..=256).collect();
    assert!(
        handler
            .send_whisper_packet(&[1], &[], 5, &too_many_channels)
            .is_err()
    );
    assert!(
        handler
            .send_whisper_packet(&[1], &[0x10000], 5, &[])
            .is_err()
    );
    assert!(handler.send_whisper_packet(&[1], &[-1], 5, &[]).is_err());
    assert!(rx.try_recv().is_err());

    // 5. Codec truncates to u8 and whispers are NOT capped at MAX_DATAGRAM_SIZE (mirrors JS).
    let max_channels: Vec<u64> = (1..=255).collect();
    let max_clients: Vec<i32> = (1..=32).collect();
    let overhead = TAG_SIZE + HEADER_SIZE + WHISPER_HEADER_SIZE + 255 * 8 + 32 * 2;
    let over_datagram_frame = MAX_DATAGRAM_SIZE - overhead + 64;
    handler
        .send_whisper_packet(
            &vec![0x44; over_datagram_frame],
            &max_clients,
            261, // truncates to 5 (261 & 0xff)
            &max_channels,
        )
        .expect("whisper over MAX_DATAGRAM_SIZE and truncated codec must succeed");
    let d3 = rx.try_recv().expect("large direct whisper");
    assert_eq!(d3.len(), MAX_DATAGRAM_SIZE + 64);
    assert_eq!(
        u16::from_be_bytes([d3[TAG_SIZE + HEADER_SIZE], d3[TAG_SIZE + HEADER_SIZE + 1]]),
        3
    );
    assert_eq!(d3[TAG_SIZE + HEADER_SIZE + 2], 5);
}

#[test]
fn send_group_whisper_packet_frames_new_protocol_and_shares_whisper_counter() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    handler.set_client_id(0x1234);
    let (tx, mut rx) = mpsc::unbounded_channel();
    *handler.send_tx.lock() = Some(tx);

    // Direct whisper takes id 0.
    handler.send_whisper_packet(&[1], &[7], 5, &[]).unwrap();
    let direct = rx.try_recv().unwrap();
    let direct_id = u16::from_be_bytes([
        direct[TAG_SIZE + HEADER_SIZE],
        direct[TAG_SIZE + HEADER_SIZE + 1],
    ]);
    assert_eq!(direct_id, 0);

    // Group whisper takes id 1 from the same counter and sets NewProtocol | Unencrypted (0xa1).
    handler
        .send_group_whisper_packet(&[0xaa, 0xbb], 0, 4, 0x0102_0304_0506_0708, 5)
        .unwrap();
    let group = rx.try_recv().unwrap();
    assert_eq!(
        group[TAG_SIZE + HEADER_SIZE - 1],
        (PacketType::VoiceWhisper as u8) | PacketFlags::Unencrypted | PacketFlags::NewProtocol
    );
    assert_eq!(group[TAG_SIZE + HEADER_SIZE - 1], 0xa1);
    assert_eq!(
        &group[TAG_SIZE + HEADER_SIZE..],
        &[
            0, 1, // voice id 1
            5, // codec
            0, // ServerGroup
            4, // ChannelFamily
            1, 2, 3, 4, 5, 6, 7, 8, // u64 target id
            0xaa, 0xbb,
        ]
    );

    // Group whispers are NOT capped at MAX_DATAGRAM_SIZE and truncate codec to u8 (mirrors JS).
    let over_group_frame =
        MAX_DATAGRAM_SIZE - (TAG_SIZE + HEADER_SIZE + GROUP_WHISPER_HEADER_SIZE) + 128;
    handler
        .send_group_whisper_packet(&vec![0x77; over_group_frame], 3, 0, 0, -1)
        .expect("large group whisper with truncated codec must succeed");
    let large = rx.try_recv().expect("large group whisper");
    assert_eq!(large.len(), MAX_DATAGRAM_SIZE + 128);
    assert_eq!(
        u16::from_be_bytes([
            large[TAG_SIZE + HEADER_SIZE],
            large[TAG_SIZE + HEADER_SIZE + 1]
        ]),
        2
    );
    assert_eq!(large[TAG_SIZE + HEADER_SIZE + 2], 0xff);

    handler
        .send_group_whisper_packet(&[0xcc], 3, 0, 0, 260)
        .expect("group whisper with codec 260 truncates to 4");
    let next = rx.try_recv().expect("next group whisper");
    assert_eq!(
        u16::from_be_bytes([
            next[TAG_SIZE + HEADER_SIZE],
            next[TAG_SIZE + HEADER_SIZE + 1]
        ]),
        3
    );
    assert_eq!(next[TAG_SIZE + HEADER_SIZE + 2], 4);
}

#[test]
fn stalled_command_hole_closes_connection_with_connection_stalled_error() {
    let mut server_crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let delivered = Arc::new(Mutex::new(Vec::<u16>::new()));
    let delivered_cb = Arc::clone(&delivered);
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(Some(Box::new(move |p| {
        delivered_cb.lock().push(p.id);
    }))));
    let closed = Arc::new(Mutex::new(Vec::<Option<Error>>::new()));
    let closed_cb = Arc::clone(&closed);
    let on_close: Arc<Mutex<Option<OnClose>>> = Arc::new(Mutex::new(Some(Box::new(move |err| {
        closed_cb.lock().push(err);
    }))));

    let t0 = Instant::now();
    {
        let mut core = handler.core.lock();
        // Deliver id=1 while id=0 is missing.
        let raw = build_encrypted_s2c_packet_with_flags(
            &mut server_crypt,
            PacketType::Command,
            0,
            1,
            0,
            b"later",
            false,
        );
        handle_raw_packet(&mut core, &raw, t0, &on_packet);

        // At 4s: still waiting, not closed, and id=1 is NOT fast-forwarded past id=0.
        check_resends_sync(&mut core, t0 + Duration::from_millis(4_000), &on_close);
        assert!(!core.closed);
        assert!(delivered.lock().is_empty());

        // Past 5s: connection closes with ConnectionStalled.
        check_resends_sync(&mut core, t0 + Duration::from_millis(5_001), &on_close);
        assert!(core.closed);
    }

    assert!(delivered.lock().is_empty());
    let closed_errors = closed.lock();
    assert_eq!(closed_errors.len(), 1);
    assert!(matches!(closed_errors[0], Some(Error::ConnectionStalled)));
}

struct FakeDatagramSocket {
    sent: Mutex<Vec<Vec<u8>>>,
    sent_notify: tokio::sync::Notify,
    inbound_tx: mpsc::UnboundedSender<std::io::Result<Vec<u8>>>,
    inbound_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<std::io::Result<Vec<u8>>>>,
    connected_peer: Mutex<Option<SocketAddr>>,
}

impl FakeDatagramSocket {
    fn new() -> Arc<Self> {
        let (inbound_tx, inbound_rx) = mpsc::unbounded_channel();
        Arc::new(Self {
            sent: Mutex::new(Vec::new()),
            sent_notify: tokio::sync::Notify::new(),
            inbound_tx,
            inbound_rx: tokio::sync::Mutex::new(inbound_rx),
            connected_peer: Mutex::new(None),
        })
    }

    fn deliver(&self, raw: Vec<u8>) {
        let _ = self.inbound_tx.send(Ok(raw));
    }

    fn deliver_error(&self, err: std::io::Error) {
        let _ = self.inbound_tx.send(Err(err));
    }

    fn sent_snapshot(&self) -> Vec<Vec<u8>> {
        self.sent.lock().clone()
    }
}

#[async_trait::async_trait]
impl DatagramSocket for FakeDatagramSocket {
    async fn connect(&self, addr: SocketAddr) -> std::io::Result<()> {
        *self.connected_peer.lock() = Some(addr);
        Ok(())
    }

    async fn send(&self, buf: &[u8]) -> std::io::Result<usize> {
        self.sent.lock().push(buf.to_vec());
        self.sent_notify.notify_waiters();
        Ok(buf.len())
    }

    async fn recv(&self, buf: &mut [u8]) -> std::io::Result<usize> {
        let mut rx = self.inbound_rx.lock().await;
        match rx.recv().await {
            Some(Ok(pkt)) => {
                let n = pkt.len().min(buf.len());
                buf[..n].copy_from_slice(&pkt[..n]);
                Ok(n)
            }
            Some(Err(err)) => Err(err),
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        "127.0.0.1:40000"
            .parse()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))
    }

    fn peer_addr(&self) -> std::io::Result<SocketAddr> {
        self.connected_peer
            .lock()
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotConnected, "not connected"))
    }
}

struct RecordingLogger {
    debug_messages: Mutex<Vec<String>>,
}

impl RecordingLogger {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            debug_messages: Mutex::new(Vec::new()),
        })
    }
}

impl Logger for RecordingLogger {
    fn debug(&self, msg: &str, _args: &[&dyn std::fmt::Display]) {
        self.debug_messages.lock().push(msg.to_string());
    }
    fn info(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
    fn warn(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
    fn error(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
}

fn build_encrypted_s2c_raw_type_packet(
    crypt: &mut Crypt,
    p_type_raw: u8,
    flags: u8,
    id: u16,
    generation: u32,
    payload: &[u8],
    dummy: bool,
) -> Vec<u8> {
    let mut header = [0u8; 3];
    header[..2].copy_from_slice(&id.to_be_bytes());
    header[2] = (p_type_raw & 0x0f) | (flags & 0xf0);
    let (key, nonce) = crypt
        .get_key_nonce(true, id, generation, p_type_raw & 0x0f, dummy)
        .expect("key nonce");
    let eax = crate::client::crypto::EAX::new(&key).expect("eax");
    let (ciphertext, tag) = eax.encrypt(&nonce, &header, payload);

    let mut raw = Vec::with_capacity(TAG_SIZE + 3 + ciphertext.len());
    raw.extend_from_slice(&tag[..TAG_SIZE]);
    raw.extend_from_slice(&header);
    raw.extend_from_slice(&ciphertext);
    raw
}

#[test]
fn unknown_packet_type_nibbles_9_to_15_pass_into_decrypt() {
    let mut server_crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let delivered = Arc::new(Mutex::new(Vec::<(u8, u16, u32, Vec<u8>)>::new()));
    let delivered_cb = Arc::clone(&delivered);
    let on_packet: Arc<Mutex<Option<OnPacket>>> = Arc::new(Mutex::new(Some(Box::new(move |p| {
        delivered_cb
            .lock()
            .push((p.type_flagged & 0x0f, p.id, p.generation_id, p.data));
    }))));

    {
        let mut core = handler.core.lock();
        let before = core.last_message_received;
        let t1 = before + Duration::from_millis(50);

        // Tampered encrypted nibble 9..=15 reaches decrypt and fails MAC cleanly.
        let mut tampered =
            build_encrypted_s2c_raw_type_packet(&mut server_crypt, 9, 0, 1, 0, b"bad", false);
        tampered[0] ^= 0xff;
        handle_raw_packet(&mut core, &tampered, t1, &on_packet);
        assert_eq!(core.last_message_received, before);
        assert!(delivered.lock().is_empty());

        // Valid encrypted packets with nibbles 9..=15 decrypt under gen 0 and deliver.
        for nibble in 9u8..=15 {
            let payload = format!("nibble-{nibble}").into_bytes();
            let raw = build_encrypted_s2c_raw_type_packet(
                &mut server_crypt,
                nibble,
                0,
                u16::from(nibble),
                0,
                &payload,
                false,
            );
            handle_raw_packet(&mut core, &raw, t1, &on_packet);
        }
        assert_eq!(core.last_message_received, t1);
    }

    let got = delivered.lock();
    assert_eq!(got.len(), 7);
    for (idx, nibble) in (9u8..=15).enumerate() {
        assert_eq!(got[idx].0, nibble);
        assert_eq!(got[idx].1, u16::from(nibble));
        assert_eq!(got[idx].2, 0);
        assert_eq!(got[idx].3, format!("nibble-{nibble}").into_bytes());
    }
    let snap = handler.traffic_snapshot();
    assert_eq!(snap.received.control.packets, 7);
}

#[test]
fn send_voice_packet_truncates_codec_to_u8() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let (tx, mut rx) = mpsc::unbounded_channel();
    *handler.send_tx.lock() = Some(tx);

    handler
        .send_voice_packet(vec![0xaa], 261)
        .expect("codec 261 truncates to 5");
    let first = rx.try_recv().expect("first voice datagram");
    assert_eq!(first[TAG_SIZE + HEADER_SIZE + 2], 5);

    handler
        .send_voice_packet(vec![0xbb], -1)
        .expect("codec -1 truncates to 255");
    let second = rx.try_recv().expect("second voice datagram");
    assert_eq!(second[TAG_SIZE + HEADER_SIZE + 2], 0xff);
}

#[test]
fn resends_increments_before_encrypt_even_when_encrypt_fails() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let closed_err: Arc<Mutex<Option<Option<Error>>>> = Arc::new(Mutex::new(None));
    let closed_err_cb = Arc::clone(&closed_err);
    let on_close: Arc<Mutex<Option<OnClose>>> = Arc::new(Mutex::new(Some(Box::new(move |err| {
        *closed_err_cb.lock() = Some(err);
    }))));

    let t0 = Instant::now();
    let key = ((PacketType::Command as i64) << 16) | 1;
    {
        let mut core = handler.core.lock();
        // Force a non-dummy ResendPacket while crypto_init_complete == false so encrypt() fails.
        core.ack_manager.insert(
            key,
            ResendPacket {
                packet: Packet {
                    type_flagged: (PacketType::Command as u8) | PacketFlags::NewProtocol,
                    id: 1,
                    client_id: 0,
                    generation_id: 0,
                    data: b"whoami".to_vec(),
                    received_at: t0,
                },
                first_send: t0,
                last_send: t0,
                retry_count: 0,
                next_interval: RESEND_BASE_INTERVAL_MS,
                dummy: false,
            },
        );
        core.ack_order.push_back(key);

        let due = t0 + Duration::from_millis(RESEND_BASE_INTERVAL_MS + 10);
        check_resends_sync(&mut core, due, &on_close);

        assert!(core.pending_sends.is_empty());
        assert_eq!(core.resends, 1);
        assert!(core.closed, "resend encrypt failure must close handler");
        let rp = core.ack_manager.get(&key).expect("resend entry kept");
        assert_eq!(rp.retry_count, 1);
        assert_eq!(rp.next_interval, RESEND_BASE_INTERVAL_MS * 2);
    }
    assert!(
        closed_err.lock().as_ref().is_some_and(Option::is_some),
        "resend encrypt failure must surface to on_close"
    );
    assert_eq!(handler.resends(), 1);
}

#[test]
fn build_and_track_packet_does_not_advance_sequence_or_window_on_encrypt_failure() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let mut core = handler.core.lock();
    core.packet_counter[PacketType::Command as usize] = 5;
    let gen_before = core.generation_counter[PacketType::Command as usize];
    let window_gen_before = core.send_window_command.get_generation(5);

    // Non-dummy encrypt fails before crypto_init_complete; counters and window must remain untouched.
    let err = core
        .build_and_track_packet(PacketType::Command, b"whoami".to_vec(), 0, false)
        .expect_err("non-dummy encrypt must fail before crypto init");
    assert!(err.to_string().contains("not") || !err.to_string().is_empty());
    assert_eq!(core.packet_counter[PacketType::Command as usize], 5);
    assert_eq!(
        core.generation_counter[PacketType::Command as usize],
        gen_before
    );
    assert_eq!(
        core.send_window_command.get_generation(5),
        window_gen_before
    );
    assert!(core.ack_manager.is_empty());
}

#[tokio::test]
async fn bind_datagram_socket_validates_address_before_checking_abort_signal() {
    let sig = AbortSignal::new();
    sig.abort_with_reason("cancelled");
    let err = PacketHandler::bind_datagram_socket("127.0.0.1:0", None, Some(&sig))
        .await
        .err()
        .expect("invalid address must fail before abort check");
    assert!(
        matches!(err, Error::InvalidAddress(_)),
        "expected InvalidAddress before abort, got {err:?}"
    );
}

#[tokio::test]
async fn packet_counters_initialize_on_start_not_in_new() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));

    {
        let core = handler.core.lock();
        assert_eq!(core.packet_counter, [0u16; 9]);
    }

    let socket = FakeDatagramSocket::new();
    let dyn_socket: Arc<dyn DatagramSocket> = Arc::clone(&socket) as Arc<dyn DatagramSocket>;
    handler.start(dyn_socket);

    {
        let core = handler.core.lock();
        assert_eq!(core.packet_counter[PacketType::Command as usize], 1);
        assert_eq!(core.packet_counter[PacketType::Init1 as usize], 101);
    }

    while socket.sent_snapshot().is_empty() {
        socket.sent_notify.notified().await;
    }
    let init1 = &socket.sent_snapshot()[0];
    let init1_id = u16::from_be_bytes([init1[TAG_SIZE], init1[TAG_SIZE + 1]]);
    assert_eq!(init1_id, 101);

    handler.close();
    if let Some(handle) = handler.take_handle() {
        let _ = handle.await;
    }
}

#[tokio::test]
async fn on_packet_runs_before_ack_manager_removal() {
    let mut server_crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let socket = FakeDatagramSocket::new();
    handler.start(Arc::clone(&socket) as Arc<dyn DatagramSocket>);

    // Track outbound command id=1 in ack_manager.
    handler.send_packet(PacketType::Command, b"whoami".to_vec(), 0);
    let ack_key = ((PacketType::Command as i64) << 16) | 1;
    assert!(handler.core.lock().ack_manager.contains_key(&ack_key));

    let seen_in_ack_manager_during_cb = Arc::new(Mutex::new(None::<bool>));
    let seen_flag = Arc::clone(&seen_in_ack_manager_during_cb);
    let core_for_cb = Arc::clone(&handler.core);
    let done_notify = Arc::new(tokio::sync::Notify::new());
    let done_notify_cb = Arc::clone(&done_notify);

    handler.set_on_packet(Box::new(move |p| {
        if (p.type_flagged & 0x0f) == PacketType::Ack as u8 {
            let present = core_for_cb.lock().ack_manager.contains_key(&ack_key);
            *seen_flag.lock() = Some(present);
        } else if (p.type_flagged & 0x0f) == PacketType::Voice as u8 {
            done_notify_cb.notify_one();
        }
    }));

    // Deliver Ack for command id=1, then a Voice sentinel so we know post-receive finished.
    let ack_raw = build_encrypted_s2c_packet_with_flags(
        &mut server_crypt,
        PacketType::Ack,
        0,
        0,
        0,
        &1u16.to_be_bytes(),
        false,
    );
    let sentinel = build_encrypted_s2c_packet_with_flags(
        &mut server_crypt,
        PacketType::Voice,
        0,
        1,
        0,
        b"done",
        false,
    );
    socket.deliver(ack_raw);
    socket.deliver(sentinel);
    done_notify.notified().await;

    assert_eq!(*seen_in_ack_manager_during_cb.lock(), Some(true));
    assert!(!handler.core.lock().ack_manager.contains_key(&ack_key));

    handler.close();
    if let Some(handle) = handler.take_handle() {
        let _ = handle.await;
    }
}

#[tokio::test]
async fn bg_task_intervals_do_not_tick_immediately_at_t0() {
    let crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let socket = FakeDatagramSocket::new();

    // Seed an already-due resend packet so we can observe the first resend_interval tick.
    let overdue = Instant::now() - Duration::from_millis(RESEND_BASE_INTERVAL_MS + 100);
    let key = ((PacketType::Command as i64) << 16) | 1;
    {
        let mut core = handler.core.lock();
        core.ack_manager.insert(
            key,
            ResendPacket {
                packet: Packet {
                    type_flagged: (PacketType::Command as u8) | PacketFlags::NewProtocol,
                    id: 1,
                    client_id: 0,
                    generation_id: 0,
                    data: b"whoami".to_vec(),
                    received_at: overdue,
                },
                first_send: overdue,
                last_send: overdue,
                retry_count: 0,
                next_interval: RESEND_BASE_INTERVAL_MS,
                dummy: false,
            },
        );
        core.ack_order.push_back(key);
    }

    handler.start(Arc::clone(&socket) as Arc<dyn DatagramSocket>);

    // Immediately after start (before RESEND_LOOP_INTERVAL_MS), neither interval ticks at t = 0.
    tokio::time::sleep(Duration::from_millis(30)).await;
    let pings_at_t0: usize = socket
        .sent_snapshot()
        .iter()
        .filter(|d| {
            d.len() >= TAG_SIZE + HEADER_SIZE
                && (d[TAG_SIZE + HEADER_SIZE - 1] & 0x0f) == PacketType::Ping as u8
        })
        .count();
    assert_eq!(pings_at_t0, 0);
    assert_eq!(handler.resends(), 0);

    // After RESEND_LOOP_INTERVAL_MS (100ms), resend ticks once while ping still has not ticked.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let pings_before_5s: usize = socket
        .sent_snapshot()
        .iter()
        .filter(|d| {
            d.len() >= TAG_SIZE + HEADER_SIZE
                && (d[TAG_SIZE + HEADER_SIZE - 1] & 0x0f) == PacketType::Ping as u8
        })
        .count();
    assert_eq!(pings_before_5s, 0);
    assert!(handler.resends() >= 1);

    handler.close();
    if let Some(handle) = handler.take_handle() {
        let _ = handle.await;
    }
}

#[tokio::test]
async fn on_open_runs_before_start_and_init1_send() {
    let crypt =
        Crypt::new(crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"));
    let handler = PacketHandler::new(crypt, Arc::new(crate::core::types::NoopLogger));
    let socket = FakeDatagramSocket::new();

    let observed = Arc::new(Mutex::new(Vec::<(SocketAddr, u16, usize)>::new()));
    let observed_cb = Arc::clone(&observed);
    let core_cb = Arc::clone(&handler.core);
    let socket_cb = Arc::clone(&socket);
    handler.set_on_open(Box::new(move |sock| {
        let peer = sock.peer_addr().expect("connected peer");
        let init1_counter = core_cb.lock().packet_counter[PacketType::Init1 as usize];
        let sent_len = socket_cb.sent_snapshot().len();
        observed_cb.lock().push((peer, init1_counter, sent_len));
    }));

    let socket_for_factory = Arc::clone(&socket);
    let factory: SocketFactory =
        Arc::new(move |_family| Ok(Arc::clone(&socket_for_factory) as Arc<dyn DatagramSocket>));

    handler
        .connect_with_options("127.0.0.1:9987", Some(&factory), None)
        .await
        .expect("connect succeeds");

    // on_open observed connected socket before start() set counters or emitted init1.
    let expected_peer: SocketAddr = "127.0.0.1:9987".parse().expect("valid addr");
    assert_eq!(*observed.lock(), vec![(expected_peer, 0, 0)]);

    // After connect_with_options returns, start() initialized counters and sends init1.
    assert_eq!(
        handler.core.lock().packet_counter[PacketType::Init1 as usize],
        101
    );
    while socket.sent_snapshot().is_empty() {
        socket.sent_notify.notified().await;
    }

    handler.close();
    if let Some(handle) = handler.take_handle() {
        let _ = handle.await;
    }
}

#[tokio::test]
async fn on_receive_error_handles_callback_panic_and_skips_post_receive() {
    let mut server_crypt = crypt_with_session_secret();
    let handler = PacketHandler::new(
        server_crypt.clone(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let socket = FakeDatagramSocket::new();
    handler.start(Arc::clone(&socket) as Arc<dyn DatagramSocket>);

    handler.send_packet(PacketType::Command, b"whoami".to_vec(), 0);
    let ack_key = ((PacketType::Command as i64) << 16) | 1;
    assert!(handler.core.lock().ack_manager.contains_key(&ack_key));

    let errors = Arc::new(Mutex::new(Vec::<String>::new()));
    let errors_cb = Arc::clone(&errors);
    handler.set_on_receive_error(Box::new(move |err| {
        errors_cb.lock().push(err.to_string());
    }));

    let received = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let received_cb = Arc::clone(&received);
    let done_notify = Arc::new(tokio::sync::Notify::new());
    let done_notify_cb = Arc::clone(&done_notify);
    handler.set_on_packet(Box::new(move |p| {
        if (p.type_flagged & 0x0f) == PacketType::Ack as u8 {
            panic!("boom on ack");
        }
        received_cb.lock().push(p.data);
        done_notify_cb.notify_one();
    }));

    let ack_raw = build_encrypted_s2c_packet_with_flags(
        &mut server_crypt,
        PacketType::Ack,
        0,
        0,
        0,
        &1u16.to_be_bytes(),
        false,
    );
    let follow_up = build_encrypted_s2c_packet_with_flags(
        &mut server_crypt,
        PacketType::Voice,
        0,
        1,
        0,
        b"after-error",
        false,
    );
    socket.deliver(ack_raw);
    socket.deliver(follow_up);
    done_notify.notified().await;

    {
        let err_msgs = errors.lock();
        assert_eq!(err_msgs.len(), 1);
        assert!(err_msgs[0].contains("boom on ack"));
    }
    // Because on_packet panicked, update_post_receive_state did NOT run for that Ack.
    assert!(handler.core.lock().ack_manager.contains_key(&ack_key));
    // And bg_task stayed alive to deliver the subsequent packet.
    assert_eq!(*received.lock(), vec![b"after-error".to_vec()]);

    handler.close();
    if let Some(handle) = handler.take_handle() {
        let _ = handle.await;
    }
}

#[tokio::test]
async fn receive_error_without_callback_logs_debug_and_stays_alive() {
    let mut server_crypt = crypt_with_session_secret();
    let logger = RecordingLogger::new();
    let handler = PacketHandler::new(server_crypt.clone(), Arc::clone(&logger) as Arc<dyn Logger>);
    let socket = FakeDatagramSocket::new();
    handler.start(Arc::clone(&socket) as Arc<dyn DatagramSocket>);

    let done_notify = Arc::new(tokio::sync::Notify::new());
    let done_notify_cb = Arc::clone(&done_notify);
    handler.set_on_packet(Box::new(move |p| {
        if p.data == b"boom" {
            panic!("malformed");
        }
        done_notify_cb.notify_one();
    }));

    socket.deliver(build_encrypted_s2c_packet_with_flags(
        &mut server_crypt,
        PacketType::Voice,
        0,
        1,
        0,
        b"boom",
        false,
    ));
    socket.deliver(build_encrypted_s2c_packet_with_flags(
        &mut server_crypt,
        PacketType::Voice,
        0,
        2,
        0,
        b"ok",
        false,
    ));
    done_notify.notified().await;

    assert!(
        logger
            .debug_messages
            .lock()
            .iter()
            .any(|m| m == "dropped a malformed packet")
    );

    handler.close();
    if let Some(handle) = handler.take_handle() {
        let _ = handle.await;
    }
}

#[tokio::test]
async fn close_and_bg_task_exit_drop_callbacks_while_delivering_on_close() {
    // 1. Explicit PacketHandler::close() drops callbacks even while PacketHandler stays alive.
    let handler = PacketHandler::new(
        crypt_with_session_secret(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let (packet_tx, mut packet_rx) = mpsc::unbounded_channel::<Packet>();
    let (close_tx, mut close_rx) = mpsc::unbounded_channel::<Option<Error>>();
    let (err_tx, mut err_rx) = mpsc::unbounded_channel::<Error>();
    handler.set_on_packet(Box::new(move |p| {
        let _ = packet_tx.send(p);
    }));
    handler.set_on_close(Box::new(move |err| {
        let _ = close_tx.send(err);
    }));
    handler.set_on_receive_error(Box::new(move |err| {
        let _ = err_tx.send(err);
    }));
    let socket = FakeDatagramSocket::new();
    handler.start(Arc::clone(&socket) as Arc<dyn DatagramSocket>);

    handler.close();
    if let Some(handle) = handler.take_handle() {
        let _ = handle.await;
    }
    // Keep `handler` alive and verify all callback channels closed cleanly.
    assert!(packet_rx.recv().await.is_none());
    assert!(close_rx.recv().await.is_none());
    assert!(err_rx.recv().await.is_none());
    assert!(!handler.is_open());

    // 2. Socket recv failure delivers on_close(Some(err)) and then drops all callbacks on exit.
    let handler2 = PacketHandler::new(
        crypt_with_session_secret(),
        Arc::new(crate::core::types::NoopLogger),
    );
    let (packet_tx2, mut packet_rx2) = mpsc::unbounded_channel::<Packet>();
    let (close_tx2, mut close_rx2) = mpsc::unbounded_channel::<Option<Error>>();
    let (err_tx2, mut err_rx2) = mpsc::unbounded_channel::<Error>();
    handler2.set_on_packet(Box::new(move |p| {
        let _ = packet_tx2.send(p);
    }));
    handler2.set_on_close(Box::new(move |err| {
        let _ = close_tx2.send(err);
    }));
    handler2.set_on_receive_error(Box::new(move |err| {
        let _ = err_tx2.send(err);
    }));
    let socket2 = FakeDatagramSocket::new();
    handler2.start(Arc::clone(&socket2) as Arc<dyn DatagramSocket>);

    socket2.deliver_error(std::io::Error::new(
        std::io::ErrorKind::ConnectionReset,
        "peer reset",
    ));
    if let Some(handle) = handler2.take_handle() {
        let _ = handle.await;
    }

    let close_event = close_rx2
        .recv()
        .await
        .expect("on_close must fire before callback drop");
    assert!(close_event.is_some());
    // Subsequent recv sees channel closure even while `handler2` is still alive.
    assert!(close_rx2.recv().await.is_none());
    assert!(packet_rx2.recv().await.is_none());
    assert!(err_rx2.recv().await.is_none());
    assert!(!handler2.is_open());
}
