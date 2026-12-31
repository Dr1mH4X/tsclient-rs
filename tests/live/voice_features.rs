//! Voice features a listener observes. Mirrors the end-of-speech case of
//! `teamspeak-js` `test/seam/live/client/voice-features.integration.test.ts`.

use tsclient_rs::Codec;

use crate::helpers::{VoiceTap, connect_voice, disconnect_all, poll_until, run_tag, sleep_ms};

const FRAME: [u8; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
const OPUS_VOICE: i32 = Codec::OpusVoice as i32;

#[tokio::test]
#[ignore = "needs TEAMSPEAK_ADDR and a live server"]
async fn send_voice_with_an_empty_frame_a_listener_gets_the_end_of_speech_as_voice_data_with_empty_data()
 {
    let run = run_tag();
    let speaker = connect_voice(&format!("ts-rs-vfb-{run}")).await;
    let listener = connect_voice(&format!("ts-rs-vfc-{run}")).await;
    let speaker_id = speaker.client_id();
    let tap = VoiceTap::on(&listener);

    for _ in 0..5 {
        speaker
            .send_voice(FRAME.to_vec(), OPUS_VOICE)
            .expect("send voice");
        sleep_ms(20).await;
    }
    speaker
        .send_voice(Vec::new(), OPUS_VOICE)
        .expect("send end of speech");
    poll_until(
        || tap.lengths_from(speaker_id).len() >= 6,
        std::time::Duration::from_secs(3),
    )
    .await;
    sleep_ms(80).await;
    let lengths = tap.lengths_from(speaker_id);

    drop(tap);
    disconnect_all(&[&speaker, &listener]).await;
    assert_eq!(lengths, vec![8, 8, 8, 8, 8, 0]);
}
