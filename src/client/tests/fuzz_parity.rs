//! Deterministic property & fuzz test parity ports from `teamspeak-js`:
//! - `src/client/handshake/chain.fuzz.test.ts`
//! - `src/client/transport/packet.fuzz.test.ts` + `generation-window.test.ts` + `packet.test.ts`
//! - `src/client/transport/quicklz.fuzz.test.ts` + `quicklz.test.ts`
//! - `src/client/transport/receive.fuzz.test.ts`
//! - `src/core/command/command.fuzz.test.ts`
//! - `src/core/helpers.fuzz.test.ts`
//! - `src/core/notifications.fuzz.test.ts`
//! - `src/core/api/rows.fuzz.test.ts`
//! - `src/client/discovery/tsdns.fuzz.test.ts`
//! - `src/stream/wire.fuzz.test.ts` + `src/stream/streams.fuzz.test.ts` (under `stream` feature)

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use crate::client::crypto::generate_identity_sync;
use crate::client::handshake::{MAX_LICENSE_BLOCKS, parse_licenses};
use crate::client::transport::{
    GenerationWindow, MAX_DATAGRAM_SIZE, MAX_DECOMPRESSED_SIZE, MAX_QUEUED_BYTES, PacketType, Qlz,
    buildC2SHeader, packetFlags, packetType, parseC2SHeader, parseS2CHeader,
};
use crate::core::command::{
    CommandExecutor, CommandOptions, CommandRequest, build_command_ordered, escape,
    is_command_name, parse_command, unescape,
};
use crate::core::helpers::{parse_i10, parse_u16, parse_u64, split_command_rows};
use crate::core::notifications::{ClientRoster, NotificationResult, handle_notification};
use crate::core::types::{
    AddrResolver, BanAddOptions, BanCriteria, BanListOptions, ChannelCreateProperties,
    ChannelGroupClientListOptions, ClientChanges, ClientFindOptions, ClientInfo, ClientListOptions,
    GroupType, PermissionTarget, ResolveSource, ResolvedAddr,
};

use super::super::*;
use super::harness::{
    FakeSocket, TestRng, abort_signal_aborted, abort_signal_timeout, complete_crypto_init,
    dummy_packet, init1_packet, make_fake_client, plain_packet, s2c_datagram, s2c_header,
    session_packet, settle, until,
};

// ---- client/handshake/chain.fuzz.test.ts --------------------------------------

#[test]
fn fuzz_license_chain_reads_to_bounded_chain_or_error_and_derives_32_byte_key_or_error() {
    let base_point = curve25519_dalek::constants::ED25519_BASEPOINT_POINT
        .compress()
        .to_bytes();
    let mut rng = TestRng::new(0xC4A1_0001);

    let make_block = |rng: &mut TestRng| -> Vec<u8> {
        let mut head = vec![0u8; 42];
        if rng.bool_one_in(2) {
            head[1..33].copy_from_slice(&base_point);
        } else {
            let random_key = rng.exact_bytes(32);
            head[1..33].copy_from_slice(&random_key);
        }
        let btype = *rng.pick(&[0u8, 2, 8, 32, 7]);
        head[33] = btype;
        let t1 = rng.next_u32();
        let t2 = rng.next_u32();
        let (before, after) = if t1 <= t2 { (t1, t2) } else { (t2, t1) };
        head[34..38].copy_from_slice(&before.to_be_bytes());
        head[38..42].copy_from_slice(&after.to_be_bytes());
        let fixed = rng.exact_bytes(6);
        let issuer_len = rng.usize_below(13);
        let mut issuer: Vec<u8> = (0..issuer_len)
            .map(|_| {
                let b = (rng.next_u32() & 0xff) as u8;
                if b == 0 { 1 } else { b }
            })
            .collect();
        issuer.push(0);

        match btype {
            0 => {
                head.extend_from_slice(&fixed[..4]);
                head.extend_from_slice(&issuer);
                head
            }
            2 => {
                head.extend_from_slice(&fixed[..5]);
                head.extend_from_slice(&issuer);
                head
            }
            8 => {
                let prop_count = rng.usize_below(5);
                head.push(fixed[0]);
                head.push(prop_count as u8);
                for _ in 0..prop_count {
                    let p = rng.bytes(6);
                    head.push(p.len() as u8);
                    head.extend_from_slice(&p);
                }
                head
            }
            _ => head,
        }
    };

    for _ in 0..300 {
        let data = match rng.usize_below(3) {
            0 => {
                let version = *rng.pick(&[1u8, 1, 1, 0, 2]);
                let nblocks = rng.usize_below(MAX_LICENSE_BLOCKS + 2);
                let mut out = vec![version];
                for _ in 0..nblocks {
                    out.extend_from_slice(&make_block(&mut rng));
                }
                out
            }
            1 => {
                let version = *rng.pick(&[1u8, 1, 0, 2]);
                let nblocks = rng.usize_below(MAX_LICENSE_BLOCKS + 2);
                let mut out = vec![version];
                for _ in 0..nblocks {
                    out.extend_from_slice(&make_block(&mut rng));
                }
                let edits = rng.usize_below(5);
                for _ in 0..edits {
                    let at = rng.usize_below(400);
                    let byte = (rng.next_u32() & 0xff) as u8;
                    if at < out.len() {
                        out[at] = byte;
                    }
                }
                let cut = rng.usize_below(400);
                if cut < out.len() && cut % 3 == 0 {
                    out.truncate(cut);
                }
                out
            }
            _ => rng.bytes(200),
        };

        if let Ok(parsed) = parse_licenses(&data)
            && let Ok(key) = parsed.derive_key()
        {
            assert_eq!(key.len(), 32);
        }
    }

    // Explicitly verify the MAX_LICENSE_BLOCKS bound rejects chains of length MAX_LICENSE_BLOCKS + 1.
    let mut oversized = vec![1u8];
    for _ in 0..=MAX_LICENSE_BLOCKS {
        let mut block = vec![0u8; 47];
        block[1..33].copy_from_slice(&base_point);
        block[33] = 0; // Intermediate
        oversized.extend_from_slice(&block);
    }
    assert!(parse_licenses(&oversized).is_err());
}

// ---- client/transport/packet.fuzz.test.ts + generation-window.test.ts + packet.test.ts ----

#[test]
fn fuzz_generation_window_and_packet_headers_over_16_bit_wrap() {
    const MOD: u32 = 1 << 16;
    const WINDOW: u32 = 1024;
    let mut rng = TestRng::new(0x9AC3_0002);

    let step_pool = [
        MOD - 1,
        MOD,
        MOD + 1,
        MOD - WINDOW,
        MOD - WINDOW + 1,
        1023,
        1024,
    ];

    let random_steps = |rng: &mut TestRng| -> Vec<u32> {
        let len = rng.usize_below(13);
        (0..len)
            .map(|_| match rng.usize_below(3) {
                0 => rng.usize_below(4) as u32,
                1 => rng.usize_below(70_001) as u32,
                _ => *rng.pick(&step_pool),
            })
            .collect()
    };

    let advanced_by = |steps: &[u32]| -> (GenerationWindow, u64) {
        let mut w = GenerationWindow::new(MOD, WINDOW);
        let mut abs: u64 = 0;
        for &s in steps {
            w.advance(s);
            abs += s as u64;
        }
        (w, abs)
    };

    // Property 1..4 across 1,500 random sequences
    for _ in 0..1_500 {
        let steps = random_steps(&mut rng);
        let (w, abs) = advanced_by(&steps);
        assert_eq!(w.generation() as u64, abs / (MOD as u64));

        let id = rng.usize_below(MOD as usize) as u32;
        assert_eq!(
            w.is_in_window(id),
            !w.is_old_packet(id) && !w.is_future_packet(id)
        );

        let offset = rng.usize_below(WINDOW as usize) as u32;
        let in_id = ((abs + offset as u64) % (MOD as u64)) as u32;
        assert!(w.is_in_window(in_id));
        assert_eq!(w.mapped_to_index(in_id), offset as i64);
        assert_eq!(
            w.get_generation(in_id) as u64,
            (abs + offset as u64) / (MOD as u64)
        );

        let behind = 1 + rng.usize_below(WINDOW as usize) as u64;
        if abs % (MOD as u64) >= behind {
            let old_id = ((abs % (MOD as u64)) - behind) as u32;
            assert!(!w.is_in_window(old_id));
            assert!(w.is_old_packet(old_id));
        }
    }

    // Property 5: ids just behind the window across the wrap are old and belong to generation 0
    for _ in 0..1_000 {
        let past = 1 + rng.usize_below((WINDOW - 1) as usize) as u32;
        let behind = 1 + rng.usize_below(WINDOW as usize) as u32;
        if behind <= past {
            continue;
        }
        let (w, _) = advanced_by(&[MOD + past]);
        let id = (past + MOD - behind) % MOD;
        assert!(w.is_old_packet(id));
        assert!(!w.is_future_packet(id));
        assert!(!w.is_in_window(id));
        assert_eq!(w.get_generation(id), 0);
    }

    // Deterministic probes from generation-window.test.ts (including small (16, 4) window + reset)
    let mut small = GenerationWindow::new(16, 4);
    small.advance(17); // base 1 of gen 1: window is 1..=4
    for id in 0u32..16 {
        let got = if small.is_old_packet(id) {
            "old"
        } else if small.is_future_packet(id) {
            "ahead"
        } else {
            "in"
        };
        let want = match id {
            0 | 13..=15 => "old",
            1..=4 => "in",
            _ => "ahead",
        };
        assert_eq!(got, want, "small window id {id}");
    }
    assert_eq!(small.get_generation(13), 0);
    small.reset();
    assert_eq!(small.generation(), 0);
    assert!(small.is_in_window(0));

    // Packet header roundtrips (packet.fuzz.test.ts + packet.test.ts)
    for _ in 0..1_000 {
        let id = (rng.next_u32() & 0xffff) as u16;
        let client_id = (rng.next_u32() & 0xffff) as u16;
        let type_flagged = (rng.next_u32() & 0xff) as u8;
        let p = Packet {
            type_flagged,
            id,
            client_id,
            generation_id: 0,
            data: Vec::new(),
            received_at: std::time::Instant::now(),
        };
        let c2s = buildC2SHeader(&p);
        assert_eq!(c2s.len(), 5);
        assert_eq!(parseC2SHeader(&c2s), (id, client_id, type_flagged));
        if let Some(pt) = packetType(&p) {
            assert_eq!((pt as u8) | packetFlags(&p), type_flagged);
        }

        let raw_len = 3 + rng.usize_below(38);
        let raw = rng.exact_bytes(raw_len);
        let (s_id, s_tf) = parseS2CHeader(&raw);
        assert_eq!(s_id, u16::from_be_bytes([raw[0], raw[1]]));
        assert_eq!(s_tf, raw[2]);
    }
}

// ---- client/transport/quicklz.fuzz.test.ts + quicklz.test.ts ------------------

fn gen_qlz_like(rng: &mut TestRng) -> Vec<u8> {
    let long = rng.bool_one_in(2);
    let compressed = !rng.bool_one_in(4);
    let flags = 0x04
        | if long { 0x02 } else { 0 }
        | if compressed { 0x01 } else { 0 }
        | if rng.bool_one_in(8) { 0x08 } else { 0 };
    let declared_pool = [
        0u32,
        1,
        5,
        64,
        300,
        0xffff,
        (MAX_DECOMPRESSED_SIZE + 1) as u32,
        u32::MAX,
    ];
    let declared = *rng.pick(&declared_pool);
    let mut out = if long {
        let mut h = vec![0u8; 9];
        h[0] = flags;
        h[1..5].copy_from_slice(&rng.next_u32().to_le_bytes());
        h[5..9].copy_from_slice(&declared.to_le_bytes());
        h
    } else {
        vec![
            flags,
            (rng.next_u32() & 0xff) as u8,
            (declared & 0xff) as u8,
        ]
    };
    out.extend_from_slice(&rng.bytes(400));
    out
}

#[test]
fn fuzz_quicklz_rejects_arbitrary_and_oversized_inputs_cleanly() {
    let mut qlz = Qlz::new();

    // Unit cases from quicklz.test.ts + receive.fuzz.test.ts
    assert_eq!(
        qlz.decompress(&[0x04, 5, 5, b'a', b'b', b'c', b'd', b'e'])
            .expect("uncompressed block"),
        b"abcde"
    );
    let lvl_err = qlz
        .decompress(&[0x08, 0, 0])
        .expect_err("level 2 must fail");
    assert!(lvl_err.to_string().contains("only level 1"));
    assert!(qlz.decompress(&[0x04]).is_err());

    let over_cap = [0x07, 9, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];
    assert!(
        qlz.decompress(&over_cap)
            .expect_err("over cap")
            .to_string()
            .contains("exceeds")
    );

    let bad_expansion = [0x07, 13, 0, 0, 0, 0x00, 0x00, 0x10, 0x00, 0, 0, 0, 0];
    assert!(
        qlz.decompress(&bad_expansion)
            .expect_err("impossible expansion")
            .to_string()
            .contains("expand to")
    );

    // 3,000 random & qlz-like payloads: never panics, always <= 1 MiB or QuickLZError
    let mut rng = TestRng::new(0x0123_4567);
    for seed in 0..3_000 {
        let input = if rng.bool_one_in(2) {
            rng.bytes(1024)
        } else {
            gen_qlz_like(&mut rng)
        };
        match qlz.decompress(&input) {
            Ok(out) => assert!(
                out.len() <= MAX_DECOMPRESSED_SIZE,
                "seed {seed} inflated past cap"
            ),
            Err(err) => assert!(
                err.to_string().contains("QuickLZ"),
                "seed {seed} unexpected error message: {err}"
            ),
        }
    }
}

// ---- client/transport/receive.fuzz.test.ts ------------------------------------

fn fuzz_command_text(rng: &mut TestRng, server_key: &str) -> String {
    let names = [
        "clientinitiv",
        "initivexpand2",
        "initserver",
        "error",
        "channellistfinished",
        "notifycliententerview",
        "notifyclientleftview",
        "notifyclientmoved",
        "notifytextmessage",
        "notifyclientpoke",
        "notifystartupload",
        "notifyunknown",
        "",
        "-1",
    ];
    let keys = [
        "alpha",
        "beta",
        "omega",
        "l",
        "proof",
        "ot",
        "aclid",
        "clid",
        "ctid",
        "cid",
        "id",
        "msg",
        "return_code",
        "reasonid",
        "targetmode",
        "target",
        "invokerid",
        "client_nickname",
        "client_servergroups",
        "client_created",
        "virtualserver_version",
        "virtualserver_icon_id",
        "status",
        "clientftfid",
        "failed_permid",
    ];
    let name = *rng.pick(&names);
    let nrows = 1 + rng.usize_below(3);
    let mut rows = Vec::with_capacity(nrows);
    for _ in 0..nrows {
        let nparams = rng.usize_below(8);
        let mut parts = Vec::with_capacity(nparams);
        for _ in 0..nparams {
            let k = *rng.pick(&keys);
            if rng.bool_one_in(6) {
                parts.push(k.to_string());
            } else {
                let val = match rng.usize_below(7) {
                    0 => String::new(),
                    1 => rng.usize_below(70_000).to_string(),
                    2 => format!("-{}", rng.usize_below(1_000_000_000)),
                    3 => "9".repeat(1 + rng.usize_below(40)),
                    4 => server_key.to_string(),
                    5 => "\\s\\p\\/\\\\x\\".to_string(),
                    _ => {
                        use base64::Engine as _;
                        base64::engine::general_purpose::STANDARD.encode(rng.bytes(48))
                    }
                };
                parts.push(format!("{k}={}", val.replace(' ', "\\s")));
            }
        }
        rows.push(parts.join(" "));
    }
    let body = rows.join("|");
    if name.is_empty() {
        body
    } else {
        format!("{name} {body}")
    }
}

fn fuzz_init1_payload(rng: &mut TestRng) -> Vec<u8> {
    let step = *rng.pick(&[0i16, 1, 2, 3, 3, 0x7f, 9, -1]);
    if step == -1 {
        return rng.bytes(300);
    }
    let expected_len = match step {
        0 | 1 => 21,
        2 => 25,
        3 => 233,
        _ => rng.usize_below(40),
    };
    let len = if rng.bool_one_in(5) {
        rng.usize_below(300)
    } else {
        expected_len
    };
    let mut payload = rng.exact_bytes(len);
    if !payload.is_empty() {
        payload[0] = step as u8;
    }
    if step == 3 && payload.len() >= 133 {
        let rand_level = rng.next_u32();
        let level = *rng.pick(&[0u32, 1, 7, u32::MAX, 100_001, rand_level]);
        payload[129..133].copy_from_slice(&level.to_be_bytes());
        if rng.bool_one_in(4) {
            for b in &mut payload[65..129] {
                *b = 0;
            }
        }
    }
    payload
}

struct FixedTestResolver;

#[async_trait::async_trait]
impl AddrResolver for FixedTestResolver {
    async fn resolve(
        &self,
        _addr: &str,
        _signal: Option<&AbortSignal>,
    ) -> Result<Vec<ResolvedAddr>, Error> {
        Ok(vec![ResolvedAddr {
            addr: "127.0.0.1:9987".into(),
            source: Some(ResolveSource::Direct.as_str().to_string()),
            expiry: None,
        }])
    }
}

async fn start_fuzz_client() -> (Arc<Client>, Arc<FakeSocket>) {
    let (client, sockets) = make_fake_client(ClientOptions {
        resolver: Some(Box::new(FixedTestResolver)),
        ..Default::default()
    });
    let c = Arc::clone(&client);
    tokio::spawn(async move {
        let _ = c
            .connect_context()
            .connect_once(false, 1, None, None, None)
            .await;
    });
    until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
    let sock = Arc::clone(&sockets.lock()[0]);
    (client, sock)
}

async fn connect_fuzz_client() -> (Arc<Client>, Arc<FakeSocket>) {
    let (client, socket) = start_fuzz_client().await;
    let mut crypt = {
        let mut inner = client.inner.lock();
        complete_crypto_init(&mut inner.crypt);
        client
            .handler
            .lock()
            .create_packet_sender()
            .set_crypt(inner.crypt.clone());
        inner.crypt.clone()
    };
    socket.deliver(session_packet(
        &mut crypt,
        PacketType::Command as u8,
        0x20,
        0,
        b"initserver aclid=7 virtualserver_version=3.13.7",
        0,
    ));
    until(|| client.status() == ClientStatus::Connected).await;
    (client, socket)
}

#[tokio::test]
async fn fuzz_receive_path_survives_arbitrary_datagrams_before_and_after_handshake() {
    let server_key = generate_identity_sync(0)
        .expect("id")
        .public_key()
        .to_string();

    // 1. Before handshake completes
    for seed in 1u32..=120 {
        let mut rng = TestRng::new(seed);
        let (client, socket) = start_fuzz_client().await;
        let mut crypt = client.inner.lock().crypt.clone();
        let fake_sig = crypt.fake_signature().to_vec();
        let count = 1 + rng.usize_below(8);
        for _ in 0..count {
            let pkt = match rng.usize_below(5) {
                0 => rng.bytes(600),
                1 => init1_packet(&fuzz_init1_payload(&mut rng)),
                2 => plain_packet(
                    &fake_sig,
                    rng.usize_below(9) as u8,
                    0,
                    rng.usize_below(10) as u16,
                    &rng.bytes(80),
                ),
                _ => {
                    let flags = (if rng.bool_one_in(3) { 0x10 } else { 0 })
                        | (if rng.bool_one_in(2) { 0x20 } else { 0 });
                    let (payload, final_flags) = match rng.usize_below(4) {
                        0 => (rng.bytes(600), flags),
                        1 => (gen_qlz_like(&mut rng), flags | 0x40),
                        _ => (fuzz_command_text(&mut rng, &server_key).into_bytes(), flags),
                    };
                    let ptype = *rng.pick(&[2u8, 3, 6, 7]);
                    dummy_packet(
                        &mut crypt,
                        ptype,
                        final_flags,
                        rng.usize_below(6) as u16,
                        &payload,
                    )
                }
            };
            socket.deliver(pkt);
        }
        settle().await;
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // 2. Once connected
    for seed in 1u32..=120 {
        let mut rng = TestRng::new(seed.wrapping_add(10_000));
        let (client, socket) = connect_fuzz_client().await;
        for name in [
            EventName::TextMessage,
            EventName::ClientEnter,
            EventName::VoiceData,
            EventName::Notification,
        ] {
            let _ = client.on(name, Arc::new(|_| {}));
        }
        let mut crypt = client.inner.lock().crypt.clone();
        let fake_sig = crypt.fake_signature().to_vec();
        let mut cmd_id = 1u16;
        let count = 1 + rng.usize_below(8);
        for _ in 0..count {
            let pkt = match rng.usize_below(6) {
                0 => rng.bytes(600),
                1 => init1_packet(&fuzz_init1_payload(&mut rng)),
                2 => plain_packet(
                    &fake_sig,
                    rng.usize_below(9) as u8,
                    0,
                    rng.usize_below(10) as u16,
                    &rng.bytes(80),
                ),
                3 => {
                    let flags = (if rng.bool_one_in(3) { 0x10 } else { 0 })
                        | (if rng.bool_one_in(2) { 0x20 } else { 0 });
                    let payload = fuzz_command_text(&mut rng, &server_key).into_bytes();
                    let ptype = *rng.pick(&[2u8, 3, 6]);
                    dummy_packet(&mut crypt, ptype, flags, cmd_id, &payload)
                }
                _ => {
                    let flags = (if rng.bool_one_in(3) { 0x10 } else { 0 })
                        | (if rng.bool_one_in(2) { 0x20 } else { 0 });
                    let (payload, final_flags) = match rng.usize_below(4) {
                        0 => (rng.bytes(600), flags),
                        1 => (gen_qlz_like(&mut rng), flags | 0x40),
                        _ => (fuzz_command_text(&mut rng, &server_key).into_bytes(), flags),
                    };
                    let ptype = *rng.pick(&[2u8, 2, 3, 6]);
                    let id = cmd_id;
                    cmd_id = cmd_id.wrapping_add(1);
                    session_packet(&mut crypt, ptype, final_flags, id, &payload, 0)
                }
            };
            socket.deliver(pkt);
        }
        settle().await;
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }
}

#[tokio::test]
async fn receive_security_invariants_rsa_memory_generations_unencrypted_and_pre_init() {
    let acks = |socket: &FakeSocket| -> usize {
        socket
            .sent_snapshot()
            .into_iter()
            .filter(|d| d.len() >= 13 && matches!(d[12] & 0x0f, 6 | 7))
            .count()
    };

    // 1. Answers one RSA challenge per connect, replays cached answer, ignores distinct challenges.
    {
        let (client, socket) = start_fuzz_client().await;
        until(|| !socket.sent_snapshot().is_empty()).await;
        let before = socket.sent_snapshot().len();

        let mut step3 = vec![0u8; 233];
        step3[0] = 3;
        step3[128] = 1;
        step3[129..133].copy_from_slice(&10u32.to_be_bytes());

        socket.deliver(init1_packet(&step3));
        until(|| socket.sent_snapshot().len() == before + 1).await;
        let answer = socket.sent_snapshot().last().expect("answer").clone();
        let alpha = client.inner.lock().crypt.alpha().to_vec();

        // Same challenge replayed: identical cached response.
        socket.deliver(init1_packet(&step3));
        until(|| socket.sent_snapshot().len() == before + 2).await;
        assert_eq!(
            &socket.sent_snapshot().last().expect("replay")[13..],
            &answer[13..]
        );

        // Distinct challenges ignored.
        for i in 0..5u32 {
            step3[129..133].copy_from_slice(&(100 + i).to_be_bytes());
            socket.deliver(init1_packet(&step3));
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(socket.sent_snapshot().len(), before + 2);
        assert_eq!(client.inner.lock().crypt.alpha(), alpha.as_slice());
        assert_eq!(client.status(), ClientStatus::Connecting);
        client.disconnect().await.expect("disconnect");
    }

    // 2. Ignores Init1 and dummy-keyed commands once connected.
    {
        let (client, socket) = connect_fuzz_client().await;
        let messages = Arc::new(Mutex::new(Vec::<String>::new()));
        let m = Arc::clone(&messages);
        let _ = client.on(
            EventName::TextMessage,
            Arc::new(move |ev| {
                if let Event::TextMessage(t) = ev {
                    m.lock().push(t.message);
                }
            }),
        );
        settle().await;
        let before = socket.sent_snapshot().len();
        let mut crypt = client.inner.lock().crypt.clone();

        socket.deliver(init1_packet(&[0x7f]));
        socket.deliver(dummy_packet(
            &mut crypt,
            2,
            0x20,
            1,
            b"notifytextmessage targetmode=1 msg=forged invokerid=2",
        ));
        socket.deliver(session_packet(
            &mut crypt,
            2,
            0x20,
            1,
            b"notifytextmessage targetmode=1 msg=real invokerid=2",
            0,
        ));
        until(|| messages.lock().len() == 1).await;
        assert_eq!(*messages.lock(), vec!["real".to_string()]);
        assert_eq!(client.status(), ClientStatus::Connected);
        assert_eq!(socket.sent_snapshot().len() - before, 1);
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // 3. Drops datagrams over MAX_DATAGRAM_SIZE unread; holds at most MAX_QUEUED_BYTES waiting.
    {
        let (client, socket) = start_fuzz_client().await;
        let mut crypt = client.inner.lock().crypt.clone();
        socket.deliver(dummy_packet(
            &mut crypt,
            2,
            0x20,
            1,
            &vec![b'a'; MAX_DATAGRAM_SIZE],
        ));
        socket.deliver(dummy_packet(&mut crypt, 2, 0x20, 2, &[b'a'; 100]));
        until(|| acks(&socket) == 1).await;
        assert_eq!(acks(&socket), 1);
        client.disconnect().await.expect("disconnect");
    }

    {
        let (client, socket) = start_fuzz_client().await;
        let mut crypt = client.inner.lock().crypt.clone();
        let payload = vec![b'a'; MAX_DATAGRAM_SIZE - 64];
        for id in 1u16..1024 {
            for ptype in [2u8, 3] {
                socket.deliver(dummy_packet(&mut crypt, ptype, 0x20, id, &payload));
            }
        }
        let max_packets = MAX_QUEUED_BYTES / payload.len();
        until(|| acks(&socket) >= max_packets).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        let taken = acks(&socket);
        assert!(taken * payload.len() <= MAX_QUEUED_BYTES);
        assert!((taken + 1) * payload.len() > MAX_QUEUED_BYTES);

        // Missing packet 0 drains the command queue and frees room for packet 1000.
        socket.deliver(dummy_packet(&mut crypt, 2, 0x20, 0, &payload));
        socket.deliver(dummy_packet(&mut crypt, 2, 0x20, 1000, &payload));
        until(|| acks(&socket) == taken + 2).await;
        client.disconnect().await.expect("disconnect");
    }

    // 4. Decrypts a packet only under the generation the window assigns (rejects generation 1).
    {
        let (client, socket) = connect_fuzz_client().await;
        let messages = Arc::new(Mutex::new(Vec::<String>::new()));
        let m = Arc::clone(&messages);
        let _ = client.on(
            EventName::TextMessage,
            Arc::new(move |ev| {
                if let Event::TextMessage(t) = ev {
                    m.lock().push(t.message);
                }
            }),
        );
        let mut crypt = client.inner.lock().crypt.clone();
        socket.deliver(session_packet(
            &mut crypt,
            2,
            0x20,
            1,
            b"notifytextmessage targetmode=1 msg=next-gen invokerid=2",
            1,
        ));
        socket.deliver(session_packet(
            &mut crypt,
            2,
            0x20,
            1,
            b"notifytextmessage targetmode=1 msg=real invokerid=2",
            0,
        ));
        until(|| messages.lock().len() == 1).await;
        assert_eq!(*messages.lock(), vec!["real".to_string()]);
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // 5. Drops unencrypted commands carrying fake_signature, while accepting plaintext ACKs.
    {
        let (client, socket) = connect_fuzz_client().await;
        let messages = Arc::new(Mutex::new(Vec::<String>::new()));
        let m = Arc::clone(&messages);
        let _ = client.on(
            EventName::TextMessage,
            Arc::new(move |ev| {
                if let Event::TextMessage(t) = ev {
                    m.lock().push(t.message);
                }
            }),
        );
        let mut crypt = client.inner.lock().crypt.clone();
        let fake_sig = crypt.fake_signature().to_vec();

        // Ping elicits a Pong carrying fake_signature.
        socket.deliver(plain_packet(&fake_sig, 4, 0, 1, &[0, 0]));
        until(|| {
            socket
                .sent_snapshot()
                .iter()
                .any(|p| p.len() >= 13 && (p[12] & 0x0f) == PacketType::Pong as u8)
        })
        .await;
        let pong = socket
            .sent_snapshot()
            .into_iter()
            .rfind(|p| p.len() >= 13 && (p[12] & 0x0f) == PacketType::Pong as u8)
            .expect("pong");
        assert_eq!(&pong[..8], fake_sig.as_slice());

        let before = socket.sent_snapshot().len();
        socket.deliver(plain_packet(
            &fake_sig,
            2,
            0x20,
            1,
            b"notifytextmessage targetmode=1 msg=injected invokerid=2",
        ));
        socket.deliver(plain_packet(
            &fake_sig,
            3,
            0x20,
            0,
            b"notifytextmessage targetmode=1 msg=injected-low invokerid=2",
        ));
        socket.deliver(plain_packet(
            &fake_sig,
            2,
            0x20,
            2,
            b"notifyclientleftview clid=7 reasonid=5",
        ));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(messages.lock().is_empty());
        assert_eq!(client.status(), ClientStatus::Connected);
        assert_eq!(socket.sent_snapshot().len(), before);

        socket.deliver(session_packet(
            &mut crypt,
            2,
            0x20,
            1,
            b"notifytextmessage targetmode=1 msg=real invokerid=2",
            0,
        ));
        until(|| messages.lock().len() == 1).await;
        assert_eq!(*messages.lock(), vec!["real".to_string()]);

        // Plaintext ACK for a real command still resolves cleanly.
        let c = Arc::clone(&client);
        let cmd_task = tokio::spawn(async move {
            c.exec_with_options(
                "whoami",
                Some(CommandOptions {
                    timeout_ms: Some(2_000),
                    ..Default::default()
                }),
            )
            .await
        });
        until(|| {
            socket
                .sent_snapshot()
                .iter()
                .any(|p| p.len() >= 13 && (p[12] & 0x0f) == PacketType::Command as u8)
        })
        .await;
        let sent_cmd = socket
            .sent_snapshot()
            .into_iter()
            .rfind(|p| p.len() >= 13 && (p[12] & 0x0f) == PacketType::Command as u8)
            .expect("sent command");
        let sent_id = u16::from_be_bytes([sent_cmd[8], sent_cmd[9]]);
        socket.deliver(plain_packet(&fake_sig, 6, 0, 1, &sent_id.to_be_bytes()));
        socket.deliver(session_packet(
            &mut crypt,
            2,
            0x20,
            2,
            b"error id=0 msg=ok return_code=1",
            0,
        ));
        assert!(cmd_task.await.expect("join").expect("whoami ok").is_empty());

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // 6. Garbage before handshake leaves no key behind for the session to use.
    {
        let (client, socket) = start_fuzz_client().await;
        for (ptype, id) in [(2u8, 5u16), (3, 5), (6, 5), (7, 5), (2, 65535), (6, 65535)] {
            socket.deliver(s2c_datagram(&[0xaa; 8], s2c_header(id, ptype), &[0xbb; 20]));
        }
        settle().await;
        let alpha = [0x11u8; 10];
        let beta = [0x22u8; 54];
        let secret = [0x33u8; 64];
        let id_clone = client.inner.lock().identity.clone();
        let mut crypt = client.inner.lock().crypt.clone();
        crypt
            .set_shared_secret(&alpha, &beta, &secret)
            .expect("shared secret");
        let mut reference = Crypt::new(id_clone);
        reference
            .set_shared_secret(&alpha, &beta, &secret)
            .expect("ref shared secret");
        for ptype in [2u8, 3, 6, 7] {
            for generation in [0u32, 1] {
                assert_eq!(
                    crypt
                        .get_key_nonce(true, 9, generation, ptype, false)
                        .expect("k1"),
                    reference
                        .get_key_nonce(true, 9, generation, ptype, false)
                        .expect("k2")
                );
            }
        }
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_timeout(5)),
            })
            .await
            .expect("disconnect");
    }
}

// ---- core/command/command.fuzz.test.ts + core/helpers.fuzz.test.ts ------------

fn random_ascii_and_unicode(rng: &mut TestRng, max_len: usize) -> String {
    let alphabet = [
        'a', 'Z', '0', ' ', '|', '=', '\\', '/', '\n', '\r', '\t', '\x00', '\u{00a0}', '\u{3000}',
        's', 'p', 'n', '_', '-', ':', '.',
    ];
    let len = rng.usize_below(max_len + 1);
    (0..len).map(|_| *rng.pick(&alphabet)).collect()
}

#[test]
fn fuzz_command_language_and_batched_row_splitting_invariants() {
    let mut rng = TestRng::new(0xC0DE_0003);

    // 1. escape/unescape roundtrip
    for _ in 0..500 {
        let s = random_ascii_and_unicode(&mut rng, 80);
        assert_eq!(unescape(&escape(&s).0), s);
    }

    // 2. build_command_ordered -> parse_command roundtrip
    for _ in 0..300 {
        let n = rng.usize_below(8);
        let mut params = Vec::new();
        for i in 0..n {
            let k = format!("key_{i}");
            let v = random_ascii_and_unicode(&mut rng, 32);
            params.push((k, v));
        }
        let refs: Vec<(&str, &str)> = params
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let encoded = build_command_ordered("cmd", &refs);
        let parsed = parse_command(&encoded).expect("valid encoded command");
        assert_eq!(parsed.name, "cmd");
        let expected: HashMap<String, String> = params.into_iter().collect();
        assert_eq!(parsed.params, expected);
    }

    // 3. Keeps parameters named after JS Object.prototype members
    let proto_parsed = parse_command("cmd __proto__= constructor=x").expect("proto cmd");
    assert_eq!(
        proto_parsed.params.get("__proto__").map(String::as_str),
        Some("")
    );
    assert_eq!(
        proto_parsed.params.get("constructor").map(String::as_str),
        Some("x")
    );
    assert!(
        !parse_command("cmd a=1")
            .expect("a=1")
            .params
            .contains_key("toString")
    );

    // 4. Arbitrary strings never panic in parse_command / split_command_rows
    for _ in 0..1_000 {
        let line = random_ascii_and_unicode(&mut rng, 200);
        let _ = parse_command(&line);
        let rows = split_command_rows(&line);
        assert!(!rows.is_empty());
        assert!(rows.len() <= line.split('|').count());
        for row in rows {
            let _ = parse_command(&row);
        }
    }

    // 5. Named batched line preserves command name and each row's own params
    let keys = [
        "clid",
        "cid",
        "ctid",
        "client_nickname",
        "msg",
        "-away",
        "x",
    ];
    let vals = ["", "1", "foo\\sbar", "a\\pb", "x\\/y", "0"];
    for _ in 0..400 {
        let name = format!("notifybatch{}", rng.usize_below(10));
        let nrows = 2 + rng.usize_below(6);
        let mut parts = Vec::with_capacity(nrows);
        for _ in 0..nrows {
            let ntok = rng.usize_below(6);
            let mut toks = Vec::with_capacity(ntok);
            for _ in 0..ntok {
                let k = *rng.pick(&keys);
                if rng.bool_one_in(4) {
                    toks.push(k.to_string());
                } else {
                    toks.push(format!("{k}={}", *rng.pick(&vals)));
                }
            }
            parts.push(toks.join(" "));
        }
        let line = format!("{name} {}", parts.join("|"));
        let split = split_command_rows(&line);
        for r in &split {
            assert!(r == &name || r.starts_with(&format!("{name} ")));
            assert_eq!(parse_command(r).map(|c| c.name), Some(name.clone()));
        }
        let non_empty: Vec<&String> = parts.iter().filter(|p| !p.is_empty()).collect();
        assert_eq!(split.len(), non_empty.len().max(1));
        for (idx, part) in non_empty.iter().enumerate() {
            let own = parse_command(&format!("{name} {part}"))
                .map(|c| c.params)
                .unwrap_or_default();
            let got = parse_command(&split[idx])
                .map(|c| c.params)
                .unwrap_or_default();
            for (k, v) in own {
                assert_eq!(got.get(&k), Some(&v));
            }
        }
    }

    // 6. Non-ASCII space-like characters are not separators
    for ch in ['\u{00a0}', '\u{3000}', '\u{0085}', '\u{2003}'] {
        let rows = split_command_rows(&format!("cid=1 channel_name=a{ch}b|cid=2 channel_name=x"));
        assert_eq!(
            parse_command(&rows[0])
                .and_then(|c| c.params.get("channel_name").cloned())
                .as_deref(),
            Some(format!("a{ch}b").as_str())
        );
    }

    // 7. Quadratic-blowup cap on distinct keys across 200 rows
    let many_keys: Vec<String> = (0..200).map(|i| format!("k{i}=1")).collect();
    let big_line = format!("notifyfoo {}", many_keys.join("|"));
    let total_len: usize = split_command_rows(&big_line).iter().map(String::len).sum();
    assert!(total_len <= 64 * big_line.len() + 4096);

    // 8. Wire number parsers + is_command_name
    for bad in [
        "-1",
        "-18446744073709551616",
        "18446744073709551616",
        "0x1ffffffffffffffff",
    ] {
        assert_eq!(parse_u64(bad), 0);
    }
    for _ in 0..1_000 {
        let s = random_ascii_and_unicode(&mut rng, 30);
        let u = parse_u16(&s);
        assert!((0..=65535).contains(&u));
        let _ = parse_i10(&s);
        let want_cmd = !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        assert_eq!(is_command_name(&s), want_cmd);
    }
    for v in [0u64, 1, 42, u32::MAX as u64, u64::MAX - 1, u64::MAX] {
        assert_eq!(parse_u64(&v.to_string()), v);
    }
}

// ---- core/notifications.fuzz.test.ts ------------------------------------------

struct MapRoster(HashMap<i32, ClientInfo>);

impl ClientRoster for MapRoster {
    fn get_client(&self, id: i32) -> Option<ClientInfo> {
        self.0.get(&id).cloned()
    }
    fn set_client(&mut self, id: i32, client: ClientInfo) {
        self.0.insert(id, client);
    }
    fn remove_client(&mut self, id: i32) -> Option<ClientInfo> {
        self.0.remove(&id)
    }
    fn move_client(&mut self, id: i32, channel_id: u64) -> Option<u64> {
        self.0.get_mut(&id).map(|c| {
            let prev = c.channel_id;
            c.channel_id = channel_id;
            prev
        })
    }
    fn update_client(&mut self, id: i32, changes: &ClientChanges) {
        if let Some(c) = self.0.get_mut(&id) {
            if let Some(ref nick) = changes.nickname {
                c.nickname = nick.clone();
            }
        }
    }
    fn set_client_channel_group(
        &mut self,
        id: i32,
        channel_id: u64,
        channel_group_id: u64,
        inherited_channel_id: u64,
    ) {
        if let Some(c) = self.0.get_mut(&id)
            && c.channel_id == channel_id
        {
            c.channel_group_id = Some(channel_group_id);
            c.channel_group_inherited_channel_id = Some(inherited_channel_id);
        }
    }
}

#[test]
fn fuzz_notifications_preserve_roster_invariants_and_handle_out_of_range_ids() {
    let names = [
        "notifycliententerview",
        "notifyclientleftview",
        "notifyclientmoved",
        "notifytextmessage",
        "notifyclientpoke",
        "notifyclientupdated",
        "notifyservergroupclientadded",
        "notifyservergroupclientdeleted",
        "notifyclientchannelgroupchanged",
        "notifychannelcreated",
        "notifychanneledited",
        "notifychannelmoved",
        "notifychanneldeleted",
        "notifychanneldescriptionchanged",
        "notifychannelpasswordchanged",
        "notifyserveredited",
        "notifychannelsubscribed",
        "notifychannelunsubscribed",
        "notifyplugincmd",
        "notifyclientchatcomposing",
        "notifyclientchatclosed",
        "notifyunknown",
    ];
    let keys = [
        "clid",
        "ctid",
        "cid",
        "target",
        "invokerid",
        "reasonid",
        "targetmode",
        "client_nickname",
        "client_unique_identifier",
        "client_type",
        "client_servergroups",
        "client_channel_group_id",
        "client_created",
        "client_lastconnected",
        "client_idle_time",
        "client_away",
        "msg",
        "invokername",
        "invokeruid",
        "reasonmsg",
        "sgid",
        "cgid",
        "cgi",
        "cluid",
        "name",
        "client_talk_power",
        "client_away_message",
        "client_input_muted",
        "client_icon_id",
        "client_talk_request",
        "cpid",
        "order",
        "data",
        "channel_name",
        "channel_flag_password",
        "virtualserver_name",
    ];
    let mut rng = TestRng::new(0x1071_0004);

    for _ in 0..800 {
        let mut roster = MapRoster(HashMap::new());
        let nclients = rng.usize_below(8);
        for _ in 0..nclients {
            let id = 1 + rng.usize_below(20) as i32;
            roster.0.insert(
                id,
                ClientInfo {
                    id,
                    nickname: format!("u{id}"),
                    channel_id: 1,
                    server_groups: Some(vec![6]),
                    ..Default::default()
                },
            );
        }
        let before: HashSet<i32> = roster.0.keys().copied().collect();
        let name = *rng.pick(&names);
        let nparams = rng.usize_below(14);
        let mut params = HashMap::new();
        for _ in 0..nparams {
            let k = *rng.pick(&keys);
            let v = match rng.usize_below(6) {
                0 => String::new(),
                1 => rng.usize_below(70_000).to_string(),
                2 => format!(
                    "{}",
                    ((rng.next_u32() as u64) << 32) | (rng.next_u32() as u64)
                ),
                3 => (*rng.pick(&["abc", "1.5", "1e3", "--1", "1,2,x,3", "6,,7"])).to_string(),
                4 => "-1".to_string(),
                _ => "18446744073709551616".to_string(),
            };
            params.insert(k.to_string(), v);
        }
        let self_id = rng.usize_below(21) as i32;
        let result = handle_notification(name, &params, self_id, &mut roster);
        let gained: Vec<i32> = roster
            .0
            .keys()
            .copied()
            .filter(|id| !before.contains(id))
            .collect();
        let lost: Vec<i32> = before
            .iter()
            .copied()
            .filter(|id| !roster.0.contains_key(id))
            .collect();

        match result {
            NotificationResult::ClientEnter { event } => {
                assert!((1..=65535).contains(&event.client.id));
                assert_eq!(roster.0.get(&event.client.id), Some(&event.client));
                assert!(gained.len() <= 1);
                assert!(lost.is_empty());
            }
            NotificationResult::ClientLeave { event, is_self } => {
                assert!(!roster.0.contains_key(&event.id));
                assert_eq!(is_self, event.id == self_id);
                assert!(gained.is_empty());
                assert!(lost.len() <= 1);
            }
            _ => {
                assert!(gained.is_empty());
                assert!(lost.is_empty());
            }
        }
    }

    // Move isolates target client; text message copies invoker_groups; out-of-range ctid -> 0.
    for _ in 0..200 {
        let mut roster = MapRoster(HashMap::new());
        for id in 1..=5 {
            roster.0.insert(
                id,
                ClientInfo {
                    id,
                    channel_id: id as u64,
                    server_groups: Some(vec![6, id as u64]),
                    ..Default::default()
                },
            );
        }
        let clid = 1 + rng.usize_below(5) as i32;
        let ctid = ((rng.next_u32() as u64) << 32) | (rng.next_u32() as u64);
        let params = HashMap::from([
            ("clid".to_string(), clid.to_string()),
            ("ctid".to_string(), ctid.to_string()),
        ]);
        let res = handle_notification("notifyclientmoved", &params, 0, &mut roster);
        assert!(matches!(res, NotificationResult::ClientMoved { .. }));
        for id in 1..=5 {
            let expected_ch = if id == clid { ctid } else { id as u64 };
            assert_eq!(roster.0[&id].channel_id, expected_ch);
        }

        let invoker = rng.usize_below(8) as i32;
        let msg_params = HashMap::from([
            ("invokerid".to_string(), invoker.to_string()),
            ("msg".to_string(), "hello".to_string()),
        ]);
        match handle_notification("notifytextmessage", &msg_params, 0, &mut roster) {
            NotificationResult::TextMessage { message } => {
                assert_eq!(message.message, "hello");
                assert_eq!(
                    message.invoker_groups,
                    roster.0.get(&invoker).and_then(|c| c.server_groups.clone())
                );
            }
            other => panic!("expected TextMessage, got {other:?}"),
        }
    }

    for bad_ctid in ["-1", "18446744073709551616", "0x1ffffffffffffffff"] {
        let mut roster = MapRoster(HashMap::new());
        let params = HashMap::from([
            ("clid".to_string(), "1".to_string()),
            ("ctid".to_string(), bad_ctid.to_string()),
        ]);
        match handle_notification("notifyclientmoved", &params, 0, &mut roster) {
            NotificationResult::ClientMoved { event } => assert_eq!(event.target_channel_id, 0),
            other => panic!("expected ClientMoved, got {other:?}"),
        }
    }
}

// ---- core/api/rows.fuzz.test.ts -----------------------------------------------

struct CannedExecutor {
    rows: Vec<HashMap<String, String>>,
}

#[async_trait::async_trait]
impl CommandExecutor for CannedExecutor {
    async fn send(
        &self,
        _request: CommandRequest,
        _options: Option<CommandOptions>,
    ) -> Result<Vec<HashMap<String, String>>, Error> {
        Ok(self.rows.clone())
    }
}

#[tokio::test]
async fn fuzz_typed_core_api_row_parsers_never_panic_and_keep_ids_within_width() {
    use crate::core::api;

    let keys = [
        "banid",
        "build",
        "cgid",
        "channel_codec",
        "channel_codec_quality",
        "channel_description",
        "channel_flag_default",
        "channel_flag_password",
        "channel_flag_permanent",
        "channel_icon_id",
        "channel_maxclients",
        "channel_name",
        "channel_needed_talk_power",
        "channel_order",
        "channel_topic",
        "cid",
        "cldbid",
        "clid",
        "client_away",
        "client_channel_group_id",
        "client_created",
        "client_database_id",
        "client_id",
        "client_idle_time",
        "client_lastconnected",
        "client_nickname",
        "client_servergroups",
        "client_type",
        "client_unique_identifier",
        "cluid",
        "connection_bytes_received_total",
        "connection_connected_time",
        "connection_ping",
        "cpid",
        "created",
        "datetime",
        "desc",
        "duration",
        "enforcements",
        "fcldbid",
        "flag_read",
        "iconid",
        "invokercldbid",
        "invokername",
        "invokeruid",
        "ip",
        "l",
        "lastnickname",
        "message",
        "msgid",
        "n",
        "name",
        "namemode",
        "nickname",
        "p",
        "permdesc",
        "permid",
        "permname",
        "permnegated",
        "permsid",
        "permskip",
        "permvalue",
        "pid",
        "platform",
        "port",
        "reason",
        "savedb",
        "sgid",
        "sortid",
        "status",
        "subject",
        "t",
        "tcid",
        "tcldbid",
        "timestamp",
        "token",
        "token_created",
        "token_id1",
        "token_id2",
        "token_type",
        "type",
        "uid",
        "version",
        "virtualserver_id",
        "virtualserver_port",
        "virtualserver_status",
        "virtualserver_unique_identifier",
    ];
    let edge_vals = [
        "",
        "-1",
        "0",
        "0x10",
        "1e3",
        "1.5",
        "-0",
        "NaN",
        "Infinity",
        " 7 ",
        "1,2,3",
        "6,,x,9",
        "18446744073709551616",
        "99999999999999999999999999",
        "-2004712318",
        "2290254978",
        "4294967296",
        "65536",
        "\\s",
        "a\\sb",
    ];

    let mut rng = TestRng::new(0xA91_0005);
    for _ in 0..120 {
        let nrows = rng.usize_below(4);
        let mut raw_rows = Vec::with_capacity(nrows);
        for _ in 0..nrows {
            let npairs = rng.usize_below(12);
            let mut pairs = Vec::with_capacity(npairs);
            for _ in 0..npairs {
                let k = *rng.pick(&keys);
                let v = match rng.usize_below(3) {
                    0 => (((rng.next_u32() as u64) << 32) | (rng.next_u32() as u64)).to_string(),
                    1 => ((rng.next_u32() as i32) as i64).to_string(),
                    _ => (*rng.pick(&edge_vals)).to_string(),
                };
                pairs.push(format!("{k}={v}"));
            }
            raw_rows.push(pairs.join(" "));
        }
        let rows: Vec<HashMap<String, String>> = split_command_rows(&raw_rows.join("|"))
            .into_iter()
            .filter_map(|line| parse_command(&line).map(|c| c.params))
            .collect();
        let exec = CannedExecutor { rows: rows.clone() };

        // Row count & ID width invariants for list_clients and list_channels.
        let clients = api::list_clients(&exec, ClientListOptions::default(), None)
            .await
            .expect("list_clients resolves");
        assert_eq!(clients.len(), rows.len());
        for c in &clients {
            assert!((0..=0xffff).contains(&c.id));
        }
        let channels = api::list_channels(&exec, None)
            .await
            .expect("list_channels resolves");
        assert_eq!(channels.len(), rows.len());

        // Exercise the full set of typed read APIs: each must return Ok or Err(Error), never panic.
        let perm = crate::core::api::PermissionKey::Name("i_client_talk_power".to_string());
        let _ = api::find_channels(&exec, "x", None).await;
        let _ = api::get_channel_info(&exec, 1, None).await;
        let _ = api::create_channel(&exec, &ChannelCreateProperties::new("x"), None).await;
        let _ = api::list_channel_permissions(&exec, 1, None).await;
        let _ = api::list_channel_client_permissions(&exec, 1, 1, None).await;
        let _ = api::find_clients(&exec, "x", ClientFindOptions::default(), None).await;
        let _ = api::get_client_properties(&exec, 1, None).await;
        let _ = api::get_client_ids(&exec, "x", None).await;
        let _ = api::get_client_uid_by_id(&exec, 1, None).await;
        let _ = api::get_client_dbid_by_uid(&exec, "x", None).await;
        let _ = api::get_client_name_by_dbid(&exec, 1, None).await;
        let _ = api::get_client_name_by_uid(&exec, "x", None).await;
        let _ = api::list_client_database(&exec, Default::default(), None).await;
        let _ = api::find_client_database(&exec, "x", None).await;
        let _ = api::find_client_database_by_uid(&exec, "x", None).await;
        let _ = api::get_client_database_info(&exec, 1, None).await;
        let _ = api::list_client_permissions(&exec, 1, None).await;
        let _ = api::list_channel_groups(&exec, None).await;
        let _ = api::create_channel_group(&exec, "x", GroupType::Regular, None).await;
        let _ = api::copy_channel_group(&exec, 1, 0, "x", GroupType::Regular, None).await;
        let _ =
            api::list_channel_group_clients(&exec, ChannelGroupClientListOptions::default(), None)
                .await;
        let _ = api::list_channel_group_permissions(&exec, 1, None).await;
        let _ = api::list_permissions(&exec, None).await;
        let _ = api::find_permission(&exec, perm.clone(), None).await;
        let _ = api::get_permission_overview(&exec, 1, 1, None).await;
        let _ = api::list_privilege_keys(&exec, None).await;
        let _ = api::list_bans(&exec, BanListOptions::default(), None).await;
        let _ = api::add_ban(
            &exec,
            &BanAddOptions {
                ip: Some("1.2.3.4".into()),
                ..Default::default()
            },
            None,
        )
        .await;
        let _ = api::find_bans(
            &exec,
            &BanCriteria {
                ip: Some("1.2.3.4".into()),
                ..Default::default()
            },
            None,
        )
        .await;
        let _ = api::list_complaints(&exec, Default::default(), None).await;
        let _ = api::list_messages(&exec, None).await;
        let _ = api::get_message(&exec, 1, None).await;
        let _ = api::view_log(&exec, Default::default(), None).await;
        let _ = api::list_server_groups(&exec, None).await;
        let _ = api::create_server_group(&exec, "x", GroupType::Regular, None).await;
        let _ = api::copy_server_group(&exec, 1, 0, "x", GroupType::Regular, None).await;
        let _ = api::list_server_group_clients(&exec, 1, Default::default()).await;
        let _ = api::get_server_groups_by_client(&exec, 1, None).await;
        let _ = api::list_server_group_permissions(&exec, 1, None).await;
        let _ = api::list_temp_passwords(&exec, None).await;
        let _ = api::list_bindings(&exec, Default::default()).await;
        let _ = api::get_server_info(&exec, None).await;
        let _ = api::get_host_info(&exec, None).await;
        let _ = api::get_instance_info(&exec, None).await;
        let _ = api::get_version(&exec, None).await;
        let _ = api::who_am_i(&exec, None).await;
        let _ = api::get_connection_info(&exec, None).await;
        let _ = api::get_server_id_by_port(&exec, 9987, None).await;
        let _ = api::list_api_keys(&exec, Default::default(), None).await;
        let _ = api::get_own_permission(&exec, perm.clone(), None).await;
        let _ = api::get_own_permissions(&exec, &[perm.clone(), perm], None).await;
        let _ = api::list_custom_properties(&exec, 1, None).await;
        let _ = api::find_custom_property(&exec, "x", "%", None).await;
        let _ = api::list_servers(&exec, Default::default()).await;
        let _ = api::create_server(&exec, "x", &Default::default(), None).await;
        let _ = api::create_server_snapshot(&exec, Default::default()).await;
        let _ = PermissionTarget::from_code(0);
    }
}

// ---- client/discovery/tsdns.fuzz.test.ts --------------------------------------

#[tokio::test]
async fn fuzz_tsdns_answer_reads_first_line_in_arbitrary_chunks_and_caps_response_size() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let mut rng = TestRng::new(0x75D4_0006);
    let canned_lines = [
        "127.0.0.1:9987",
        "10.0.0.1:9987 10.0.0.2:9988",
        "404",
        "errors",
        "  ",
        "a b",
        "\r",
        "host.example:1234",
        "",
    ];

    for _ in 0..25 {
        let line = *rng.pick(&canned_lines);
        let tail = if rng.bool_one_in(2) {
            "ignored-second-line"
        } else {
            ""
        };
        let chunk_size = 1 + rng.usize_below(7);
        let full = format!("{line}\n{tail}").into_bytes();

        let expected: Vec<String> = {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed == "404" || trimmed == "errors" {
                Vec::new()
            } else {
                trimmed.split_whitespace().map(str::to_string).collect()
            }
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr").to_string();
        let full_c = full.clone();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut req = [0u8; 256];
            let _ = sock.read(&mut req).await;
            for chunk in full_c.chunks(chunk_size) {
                let _ = sock.write_all(chunk).await;
            }
            let _ = sock.shutdown().await;
        });

        let got = crate::lookup_tsdns(&addr, "example.com", None)
            .await
            .expect("lookup_tsdns");
        assert_eq!(got, expected);
        server.await.expect("server join");
    }
}

// ---- stream/wire.fuzz.test.ts + stream/streams.fuzz.test.ts -------------------

#[cfg(feature = "stream")]
#[tokio::test]
async fn fuzz_stream_wire_and_streams_notification_sequences() {
    use crate::stream::wire::{ParsedSignal, parse_signal};
    use crate::stream::{PublishOptions, Streams};

    let mut rng = TestRng::new(0x57EA_0007);

    // 1. parse_signal never panics on arbitrary text or JSON; raw returns exact input.
    for _ in 0..400 {
        let s = random_ascii_and_unicode(&mut rng, 150);
        if let ParsedSignal::Raw(raw) = parse_signal(&s) {
            assert_eq!(raw.json, s);
        }
    }
    for json in [
        "null",
        "true",
        "42",
        "\"hello\"",
        "[]",
        "{}",
        r#"{"cmd":"iceCandidate","args":{"sdp":"c","mLine":-1}}"#,
        r#"{"cmd":"iceCandidate","args":{"sdp":"c","mLine":65536}}"#,
        r#"{"cmd":"iceCandidate","args":{"sdp":"c","mLine":1.5}}"#,
        r#"{"cmd":"iceCandidate","args":{"sdp":"c","mLine":0,"mid":"0"}}"#,
        r#"{"cmd":"offer","args":{"offer":"v=0"}}"#,
        r#"{"cmd":"answer","args":{"answer":"v=0"}}"#,
    ] {
        let parsed = parse_signal(json);
        match parsed {
            ParsedSignal::Offer(_)
            | ParsedSignal::Answer(_)
            | ParsedSignal::Candidate(_)
            | ParsedSignal::Raw(_) => {}
        }
    }

    // 2. Streams handles arbitrary notification sequences without panicking and never
    //    sends stopstream for a stream it did not publish.
    let notif_names = [
        "notifystreamstarted",
        "notifystreaminfo",
        "notifyjoinstreamrequest",
        "notifyrespondjoinstreamrequest",
        "notifystreamsignaling",
        "notifystreamclientjoined",
        "notifystreamclientleft",
        "notifystreamstopped",
        "notifyclientupdated",
        "notifyunknown",
    ];
    let notif_keys = [
        "id",
        "clid",
        "name",
        "type",
        "access",
        "accessibility",
        "mode",
        "bitrate",
        "viewer_limit",
        "viewer",
        "audio",
        "msg",
        "is_remove",
        "decision",
        "offer",
        "json",
        "reason",
        "return_code",
    ];
    let notif_vals = [
        "a",
        "b",
        "",
        "0",
        "1",
        "2",
        "7",
        "-1",
        "65536",
        "9999999999",
    ];

    for _ in 0..30 {
        let client = Arc::new(
            Client::new(
                generate_identity_sync(0).expect("id"),
                "127.0.0.1:9987".into(),
                "Bot".into(),
                ClientOptions::default(),
            )
            .expect("client"),
        );
        let sent = Arc::new(Mutex::new(Vec::<String>::new()));
        let sent_c = Arc::clone(&sent);
        let inner_w = Arc::downgrade(&client.inner);
        client.set_stream_test_connected(7);
        {
            let mut inner = client.inner.lock();
            inner.capabilities =
                crate::client::capabilities::parse_server_capabilities(&HashMap::from([
                    (
                        "virtualserver_version".to_string(),
                        "6.0.0-beta13.1".to_string(),
                    ),
                    (
                        "virtualserver_capability_extensions".to_string(),
                        "STREAM_P2P".to_string(),
                    ),
                ]));
        }
        client.install_stream_test_handler(move |line: String| {
            sent_c.lock().push(line.clone());
            if let Some(rc) = line
                .split_whitespace()
                .find_map(|p| p.strip_prefix("return_code="))
                .and_then(|s| s.parse::<i32>().ok())
                && let Some(inner) = inner_w.upgrade()
            {
                inner.lock().cmd_track.resolve(rc, None);
            }
            Box::pin(async { Ok(()) })
        });

        let streams = Streams::new(&client, Default::default());
        let nnotes = rng.usize_below(25);
        for _ in 0..nnotes {
            let nname = *rng.pick(&notif_names);
            let np = rng.usize_below(6);
            let mut line = nname.to_string();
            for _ in 0..np {
                line.push(' ');
                line.push_str(rng.pick(&notif_keys));
                line.push('=');
                line.push_str(rng.pick(&notif_vals));
            }
            client.inject_stream_test_line(7, &line);
        }
        settle().await;
        for info in streams.list() {
            assert!(!info.id.is_empty());
        }
        streams.dispose();
        settle().await;
        assert!(
            !sent.lock().iter().any(|l| l.starts_with("stopstream ")),
            "must never send stopstream for a stream it did not publish"
        );

        // Also test publish + notifications + disconnect clears streams.list().
        let streams2 = Streams::new(&client, Default::default());
        let pub_handle = tokio::spawn({
            let s = streams2.clone();
            async move { s.publish(PublishOptions::new("mine")).await }
        });
        settle().await;
        client.inject_stream_test_line(7, "notifystreamstarted id=s1 clid=9 name=Other mode=1");
        settle().await;
        client.trigger_stream_test_disconnect(None);
        until(|| streams2.list().is_empty()).await;
        assert!(streams2.list().is_empty());
        let _ = pub_handle.await;
    }
}
