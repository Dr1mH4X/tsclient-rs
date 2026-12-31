//! What the server relays: a speaker's own state (away, input-muted, no input
//! hardware), a listener's (output-muted, no output hardware), and the frame
//! sizes it accepts. Mirrors `teamspeak-js`
//! `test/seam/live/client/voice-relay.integration.test.ts`; the cases that need
//! a ServerQuery administrator (talk power, channel subscriptions) are not
//! ported.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use tsclient_rs::{
    Client, ClientOptions, ClientUpdateProperties, Codec, GroupWhisperScope, GroupWhisperTarget,
    MAX_VOICE_FRAME_SIZE, WhisperTargets,
};

use crate::helpers::{
    HeardFrame, VOICE, VoiceTap, client_options, connect_voice, connect_voice_with, disconnect_all,
    packet_type, poll_until, rewriting_socket_factory, run_tag, sleep_ms, update_and_wait_for_peer,
};

const FRAME: [u8; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
const NEGATIVE_FRAMES: usize = 10;
const POSITIVE_MAX_FRAMES: usize = 20;
const OPUS_VOICE: i32 = Codec::OpusVoice as i32;
const OPUS_MUSIC: i32 = Codec::OpusMusic as i32;

/// A speaker and a listener in the server's default channel.
struct Pair {
    speaker: Client,
    listener: Client,
}

impl Pair {
    async fn connect(tag: &str) -> Self {
        let run = run_tag();
        let speaker = connect_voice(&format!("ts-rs-rls-{tag}-{run}")).await;
        let listener = connect_voice(&format!("ts-rs-rll-{tag}-{run}")).await;
        Self { speaker, listener }
    }

    async fn disconnect(&self) {
        disconnect_all(&[&self.speaker, &self.listener]).await;
    }

    fn send_frame(&self, whisper: bool) {
        if whisper {
            self.speaker
                .send_whisper(
                    &FRAME,
                    &WhisperTargets::clients(vec![self.listener.client_id()]),
                    OPUS_VOICE,
                )
                .expect("send whisper");
        } else {
            self.speaker
                .send_voice(FRAME.to_vec(), OPUS_VOICE)
                .expect("send voice");
        }
    }

    fn speaker_frames(&self, whisper: bool) -> impl Fn(&HeardFrame) -> bool + use<> {
        let speaker_id = self.speaker.client_id();
        move |frame| frame.client_id == speaker_id && frame.whisper == whisper
    }

    /// Negative check: send `NEGATIVE_FRAMES` frames and wait briefly to make
    /// sure none leak through.
    async fn heard(&self, whisper: bool) -> usize {
        let tap = VoiceTap::on(&self.listener);
        for _ in 0..NEGATIVE_FRAMES {
            self.send_frame(whisper);
            sleep_ms(20).await;
        }
        sleep_ms(200).await;
        tap.count(self.speaker_frames(whisper))
    }

    /// Positive check: stop sending once a frame reaches the listener, with up
    /// to three tries when a state change takes a moment to reach the relay.
    async fn heard_some(&self, whisper: bool) -> usize {
        let matches = self.speaker_frames(whisper);
        for attempt in 1..=3 {
            if attempt > 1 {
                sleep_ms(250).await;
            }
            let tap = VoiceTap::on(&self.listener);
            for _ in 0..POSITIVE_MAX_FRAMES {
                if tap.count(&matches) > 0 {
                    break;
                }
                self.send_frame(whisper);
                sleep_ms(20).await;
            }
            poll_until(|| tap.count(&matches) > 0, Duration::from_millis(300)).await;
            let count = tap.count(&matches);
            if count > 0 {
                return count;
            }
        }
        0
    }
}

/// Set some of `who`'s state, run `check` while it is active, and set it back.
async fn with_state<T>(
    who: &Client,
    peer: &Client,
    on: ClientUpdateProperties,
    off: ClientUpdateProperties,
    check: impl AsyncFnOnce() -> T,
) -> T {
    update_and_wait_for_peer(who, peer, &on).await;
    let result = check().await;
    update_and_wait_for_peer(who, peer, &off).await;
    result
}

fn away(value: bool) -> ClientUpdateProperties {
    ClientUpdateProperties {
        away: Some(value),
        ..ClientUpdateProperties::default()
    }
}

fn input_muted(value: bool) -> ClientUpdateProperties {
    ClientUpdateProperties {
        input_muted: Some(value),
        ..ClientUpdateProperties::default()
    }
}

fn input_hardware(value: bool) -> ClientUpdateProperties {
    ClientUpdateProperties {
        input_hardware: Some(value),
        ..ClientUpdateProperties::default()
    }
}

fn output_muted(value: bool) -> ClientUpdateProperties {
    ClientUpdateProperties {
        output_muted: Some(value),
        ..ClientUpdateProperties::default()
    }
}

fn output_hardware(value: bool) -> ClientUpdateProperties {
    ClientUpdateProperties {
        output_hardware: Some(value),
        ..ClientUpdateProperties::default()
    }
}

#[tokio::test]
#[ignore = "needs TEAMSPEAK_ADDR and a live server"]
async fn relays_voice_and_whispers_in_the_channel_by_default() {
    let pair = Pair::connect("def").await;
    assert!(pair.heard_some(false).await > 0, "voice");
    assert!(pair.heard_some(true).await > 0, "whisper");
    pair.disconnect().await;
}

#[tokio::test]
#[ignore = "needs TEAMSPEAK_ADDR and a live server"]
async fn relays_nothing_from_a_speaker_that_is_away_input_muted_or_without_input_hardware() {
    let pair = Pair::connect("spk").await;
    let states = [
        ("away", away(true), away(false)),
        ("input muted", input_muted(true), input_muted(false)),
        (
            "no input hardware",
            input_hardware(false),
            input_hardware(true),
        ),
    ];
    for (label, on, off) in states {
        let (voice, whisper) = with_state(&pair.speaker, &pair.listener, on, off, async || {
            (pair.heard(false).await, pair.heard(true).await)
        })
        .await;
        assert_eq!(voice, 0, "voice while {label}");
        assert_eq!(whisper, 0, "whisper while {label}");
        assert!(pair.heard_some(false).await > 0, "voice after {label}");
    }
    pair.disconnect().await;
}

#[tokio::test]
#[ignore = "needs TEAMSPEAK_ADDR and a live server"]
async fn sends_nothing_to_a_listener_that_is_output_muted_or_without_output_hardware_but_does_to_one_away()
 {
    let pair = Pair::connect("lsn").await;
    let states = [
        ("output muted", output_muted(true), output_muted(false)),
        (
            "no output hardware",
            output_hardware(false),
            output_hardware(true),
        ),
    ];
    for (label, on, off) in states {
        let (voice, whisper) = with_state(&pair.listener, &pair.speaker, on, off, async || {
            (pair.heard(false).await, pair.heard(true).await)
        })
        .await;
        assert_eq!(voice, 0, "voice while listener {label}");
        assert_eq!(whisper, 0, "whisper while listener {label}");
    }
    let heard_while_away = with_state(
        &pair.listener,
        &pair.speaker,
        away(true),
        away(false),
        async || pair.heard_some(false).await,
    )
    .await;
    assert!(heard_while_away > 0, "listener away");
    pair.disconnect().await;
}

/// Send with `send` until the listener receives a frame of `size` bytes from
/// `from_id`, with up to three tries; voice runs end with an empty frame.
async fn heard_some_of_length(
    pair: &Pair,
    from_id: i32,
    size: usize,
    whisper: bool,
    send: impl Fn(),
) -> usize {
    let matches = |frame: &HeardFrame| {
        frame.client_id == from_id && frame.whisper == whisper && frame.len == size
    };
    for attempt in 1..=3 {
        if attempt > 1 {
            sleep_ms(250).await;
        }
        let tap = VoiceTap::on(&pair.listener);
        for _ in 0..POSITIVE_MAX_FRAMES {
            if tap.count(matches) > 0 {
                break;
            }
            send();
            sleep_ms(20).await;
        }
        if !whisper {
            pair.speaker
                .send_voice(Vec::new(), OPUS_MUSIC)
                .expect("send end of speech");
        }
        poll_until(|| tap.count(matches) > 0, Duration::from_millis(300)).await;
        let count = tap.count(matches);
        if count > 0 {
            return count;
        }
    }
    0
}

#[tokio::test]
#[ignore = "needs TEAMSPEAK_ADDR and a live server"]
async fn relays_484_byte_voice_frames_and_600_byte_whispers_while_the_server_drops_a_485_byte_voice_frame()
 {
    let pair = Pair::connect("len").await;
    let speaker_id = pair.speaker.client_id();
    let max_frame = vec![0x5a_u8; MAX_VOICE_FRAME_SIZE];

    let heard_max = heard_some_of_length(&pair, speaker_id, MAX_VOICE_FRAME_SIZE, false, || {
        pair.speaker
            .send_voice(max_frame.clone(), OPUS_MUSIC)
            .expect("send 484-byte voice frame");
    })
    .await;
    assert!(heard_max > 0, "484-byte voice frame");

    assert!(
        pair.speaker
            .send_voice(vec![0; MAX_VOICE_FRAME_SIZE + 1], OPUS_MUSIC)
            .is_err(),
        "the client refuses a 485-byte voice frame"
    );

    // Bypass the client's guard through the socket factory: append one byte to
    // outgoing 500-byte Voice datagrams so a 501-byte packet carrying a
    // 485-byte frame reaches the server.
    let pad_voice = Arc::new(AtomicBool::new(false));
    let padded_sent = Arc::new(AtomicUsize::new(0));
    let padded = {
        let pad_voice = Arc::clone(&pad_voice);
        let padded_sent = Arc::clone(&padded_sent);
        let options = ClientOptions {
            socket_factory: Some(rewriting_socket_factory(Arc::new(move |datagram| {
                if pad_voice.load(Ordering::Acquire)
                    && datagram.len() == 500
                    && packet_type(datagram) == Some(VOICE)
                {
                    padded_sent.fetch_add(1, Ordering::AcqRel);
                    let mut bigger = datagram.to_vec();
                    bigger.push(0x5a);
                    return Some(bigger);
                }
                Some(datagram.to_vec())
            }))),
            ..client_options()
        };
        connect_voice_with(&format!("ts-rs-rlp-{}", run_tag()), options).await
    };
    // Measure once, no retry: zero frames is the expected server behaviour.
    let tap = VoiceTap::on(&pair.listener);
    pad_voice.store(true, Ordering::Release);
    for _ in 0..NEGATIVE_FRAMES {
        padded
            .send_voice(max_frame.clone(), OPUS_MUSIC)
            .expect("send padded voice frame");
        sleep_ms(15).await;
    }
    pad_voice.store(false, Ordering::Release);
    padded
        .send_voice(Vec::new(), OPUS_MUSIC)
        .expect("send end of speech");
    sleep_ms(250).await;
    let padded_id = padded.client_id();
    let dropped_heard = tap.count(|frame| frame.client_id == padded_id && frame.len > 0);
    drop(tap);
    disconnect_all(&[&padded]).await;
    assert_eq!(
        padded_sent.load(Ordering::Acquire),
        NEGATIVE_FRAMES,
        "501-byte voice datagrams sent"
    );
    assert_eq!(dropped_heard, 0, "485-byte voice frame sent on the wire");

    let big_whisper = vec![0x5a_u8; 600];
    let listener_id = pair.listener.client_id();
    let heard_direct = heard_some_of_length(&pair, speaker_id, 600, true, || {
        pair.speaker
            .send_whisper(
                &big_whisper,
                &WhisperTargets::clients(vec![listener_id]),
                OPUS_MUSIC,
            )
            .expect("send 600-byte whisper");
    })
    .await;
    assert!(heard_direct > 0, "600-byte direct whisper");
    let heard_group = heard_some_of_length(&pair, speaker_id, 600, true, || {
        pair.speaker
            .send_group_whisper(
                &big_whisper,
                GroupWhisperTarget::all_clients(GroupWhisperScope::AllChannels),
                OPUS_MUSIC,
            )
            .expect("send 600-byte group whisper");
    })
    .await;
    assert!(heard_group > 0, "600-byte group whisper");
    pair.disconnect().await;
}
