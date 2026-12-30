//! Init1 handshake protocol — mirrors `teamspeak-js/src/handshake/crypt-handshake.ts`

#[cfg(test)]
use std::time::Instant;

use rand::Rng;

use crate::Error;
use crate::client::crypto::crypt::{AnsweredInit1Challenge, Crypt, MAX_RSA_CHALLENGE_LEVEL};
use crate::core::command::build_command_ordered;
use crate::core::errors::{HandshakeError, PuzzleTooHardError};
#[cfg(test)]
use crate::core::types::AbortSignal;

pub const INIT_VERSION: u32 = 1566914096;

const INIT_VERSION_LEN: usize = 4;
const INIT_TYPE_LEN: usize = 1;
const INIT_STEP_LEN: usize = 21;

/// RSA puzzle difficulty and solve duration recorded for a connection attempt (mirrors JS `puzzleOf`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PuzzleInfo {
    pub level: u32,
    pub duration_ms: f64,
}

/// Return the RSA puzzle level and solve duration for `crypt` (0 / 0.0 if none was solved).
pub fn puzzle_of(crypt: &Crypt) -> PuzzleInfo {
    match crypt.answered_init1_challenge {
        Some(ref answered) => PuzzleInfo {
            level: answered.level,
            duration_ms: answered.duration_ms,
        },
        None => PuzzleInfo {
            level: 0,
            duration_ms: 0.0,
        },
    }
}

/// Async counterpart of `process_init1` that solves step-3 RSA puzzles in
/// [`crate::client::crypto::crypt::SQUARINGS_PER_SLICE`] chunks without blocking the executor.
#[cfg(test)]
pub(crate) async fn process_init1_async(
    crypt: &mut Crypt,
    data: Option<&[u8]>,
    signal: Option<&AbortSignal>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(d) = data else {
        return Ok(Some(build_init1_start_packet()));
    };
    if d.is_empty() {
        return Ok(None);
    }
    if d[0] == 3 {
        return build_init1_step4_packet_async(crypt, d, signal).await;
    }
    process_init1(crypt, Some(d))
}

/// Handle the TS3INIT1 handshake steps.
/// Returns the response bytes to send, or None if nothing should be sent.
pub fn process_init1(crypt: &mut Crypt, data: Option<&[u8]>) -> Result<Option<Vec<u8>>, Error> {
    let Some(data) = data else {
        return Ok(Some(build_init1_start_packet()));
    };
    if data.is_empty() {
        return Ok(None);
    }
    if data[0] == 0x7f {
        return Ok(Some(build_init1_start_packet()));
    }

    match data[0] {
        0 => build_init1_step1_packet(data),
        1 => build_init1_step2_packet(data),
        2 => build_init1_step3_packet(data),
        3 => build_init1_step4_packet(crypt, data),
        _ => Ok(None),
    }
}

fn build_init1_start_packet() -> Vec<u8> {
    let mut buf = vec![0u8; INIT_VERSION_LEN + INIT_TYPE_LEN + 4 + 4 + 8];
    buf[..4].copy_from_slice(&INIT_VERSION.to_be_bytes());
    buf[4] = 0x00;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let now = if now > 0xffff_ffff {
        0xffff_ffff
    } else {
        now as u32
    };
    buf[5..9].copy_from_slice(&now.to_be_bytes());

    let rng: [u8; 4] = rand::rngs::OsRng.r#gen();
    buf[9..13].copy_from_slice(&rng);

    buf
}

fn build_init1_step1_packet(data: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    if data.len() != INIT_STEP_LEN {
        return Ok(None);
    }

    let ts_rand_offset = INIT_VERSION_LEN + INIT_TYPE_LEN + 4;
    let ts_rand_bytes: [u8; 4] = data[ts_rand_offset..ts_rand_offset + 4]
        .try_into()
        .map_err(|_| Error::Teamspeak("invalid init1 step 1 packet length".into()))?;
    let ts_rand = u32::from_le_bytes(ts_rand_bytes);

    let mut buf = vec![0u8; INIT_TYPE_LEN + 16 + 4];
    buf[0] = 0x01;
    buf[INIT_TYPE_LEN + 16..INIT_TYPE_LEN + 16 + 4].copy_from_slice(&ts_rand.to_be_bytes());
    Ok(Some(buf))
}

fn build_init1_step2_packet(data: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    if data.len() != INIT_STEP_LEN {
        return Ok(None);
    }

    let mut buf = vec![0u8; INIT_VERSION_LEN + INIT_TYPE_LEN + 16 + 4];
    buf[..4].copy_from_slice(&INIT_VERSION.to_be_bytes());
    buf[4] = 0x02;
    buf[5..].copy_from_slice(&data[1..21]);
    Ok(Some(buf))
}

fn build_init1_step3_packet(data: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    let expected_len = INIT_VERSION_LEN + INIT_TYPE_LEN + 16 + 4;
    if data.len() != expected_len {
        return Ok(None);
    }

    let mut buf = vec![0u8; INIT_TYPE_LEN + 64 + 64 + 4 + 100];
    buf[0] = 0x03;
    buf[INIT_TYPE_LEN + 64 - 1] = 1;
    buf[INIT_TYPE_LEN + 64 + 64 - 1] = 1;
    buf[INIT_TYPE_LEN + 64 + 64..INIT_TYPE_LEN + 64 + 64 + 4].copy_from_slice(&1u32.to_be_bytes());
    Ok(Some(buf))
}

fn build_init1_step4_packet(crypt: &mut Crypt, data: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    let expected_len = INIT_TYPE_LEN + 64 + 64 + 4 + 100;
    if data.len() != expected_len {
        return Ok(None);
    }

    if let Some(ref answered) = crypt.answered_init1_challenge {
        if answered.challenge.as_slice() == data {
            return Ok(Some(answered.response.clone()));
        }
        tracing::debug!("ignoring distinct init1 step 3 challenge after one was already answered");
        return Ok(None);
    }

    if crypt.solving_init1_challenge {
        return Ok(None);
    }

    let level_bytes: [u8; 4] = data[1 + 128..1 + 128 + 4]
        .try_into()
        .map_err(|_| Error::Teamspeak("invalid init1 step 3 packet length".into()))?;
    let level = u32::from_be_bytes(level_bytes);
    if level > MAX_RSA_CHALLENGE_LEVEL {
        return Err(Error::PuzzleTooHard(PuzzleTooHardError::new(
            level,
            MAX_RSA_CHALLENGE_LEVEL,
        )));
    }

    Err(Error::Handshake(HandshakeError::new(
        "init1 step 3 puzzle requires process_init1_async",
    )))
}

#[cfg(test)]
async fn build_init1_step4_packet_async(
    crypt: &mut Crypt,
    data: &[u8],
    signal: Option<&AbortSignal>,
) -> Result<Option<Vec<u8>>, Error> {
    let expected_len = INIT_TYPE_LEN + 64 + 64 + 4 + 100;
    if data.len() != expected_len {
        return Ok(None);
    }

    if let Some(ref answered) = crypt.answered_init1_challenge {
        if answered.challenge.as_slice() == data {
            return Ok(Some(answered.response.clone()));
        }
        tracing::debug!("ignoring distinct init1 step 3 challenge after one was already answered");
        return Ok(None);
    }
    if crypt.solving_init1_challenge {
        return Ok(None);
    }

    let level_bytes: [u8; 4] = data[1 + 128..1 + 128 + 4]
        .try_into()
        .map_err(|_| Error::Teamspeak("invalid init1 step 3 packet length".into()))?;
    let level = u32::from_be_bytes(level_bytes);
    if level > MAX_RSA_CHALLENGE_LEVEL {
        return Err(Error::PuzzleTooHard(PuzzleTooHardError::new(
            level,
            MAX_RSA_CHALLENGE_LEVEL,
        )));
    }

    struct SolvingGuard<'a>(&'a mut bool);
    impl Drop for SolvingGuard<'_> {
        fn drop(&mut self) {
            *self.0 = false;
        }
    }

    let crypt_snapshot = crypt.clone();
    crypt.solving_init1_challenge = true;
    let guard = SolvingGuard(&mut crypt.solving_init1_challenge);
    let started = Instant::now();
    let solved = crypt_snapshot
        .solve_rsa_challenge(data, 1, level, signal)
        .await;
    drop(guard);
    let y = solved?;
    let duration_ms = started.elapsed().as_secs_f64() * 1000.0;

    Ok(Some(finish_init1_step4_packet(
        crypt,
        data,
        &y,
        level,
        duration_ms,
    )))
}

pub(crate) fn finish_init1_step4_packet(
    crypt: &mut Crypt,
    data: &[u8],
    y: &[u8],
    level: u32,
    duration_ms: f64,
) -> Vec<u8> {
    let alpha_tmp = crypt.new_alpha();
    let alpha_b64 = base64_encode(&alpha_tmp);
    let omega_b64 = crypt.identity.public_key().to_string();

    let cmd = build_command_ordered(
        "clientinitiv",
        &[
            ("alpha", &alpha_b64),
            ("omega", &omega_b64),
            ("ot", "1"),
            ("ip", ""),
        ],
    );
    let cmd_bytes = cmd.as_bytes();

    let mut buf = vec![0u8; INIT_VERSION_LEN + INIT_TYPE_LEN + 232 + 64 + cmd_bytes.len()];
    buf[..4].copy_from_slice(&INIT_VERSION.to_be_bytes());
    buf[4] = 0x04;
    buf[5..5 + 232].copy_from_slice(&data[1..233]);
    buf[5 + 232..5 + 232 + 64].copy_from_slice(&y[..64]);
    buf[5 + 232 + 64..].copy_from_slice(cmd_bytes);

    crypt.answered_init1_challenge = Some(AnsweredInit1Challenge {
        challenge: data.to_vec(),
        response: buf.clone(),
        level,
        duration_ms,
    });

    buf
}

pub(crate) fn prepare_step3_challenge(
    crypt: &mut Crypt,
    data: &[u8],
) -> Result<Step3Preparation, Error> {
    let expected_len = INIT_TYPE_LEN + 64 + 64 + 4 + 100;
    if data.len() != expected_len {
        return Ok(Step3Preparation::Ignore);
    }

    if let Some(ref answered) = crypt.answered_init1_challenge {
        if answered.challenge.as_slice() == data {
            return Ok(Step3Preparation::Cached(answered.response.clone()));
        }
        tracing::debug!("ignoring distinct init1 step 3 challenge after one was already answered");
        return Ok(Step3Preparation::Ignore);
    }
    if crypt.solving_init1_challenge {
        return Ok(Step3Preparation::Ignore);
    }

    let level_bytes: [u8; 4] = data[1 + 128..1 + 128 + 4]
        .try_into()
        .map_err(|_| Error::Teamspeak("invalid init1 step 3 packet length".into()))?;
    let level = u32::from_be_bytes(level_bytes);
    if level > MAX_RSA_CHALLENGE_LEVEL {
        return Err(Error::PuzzleTooHard(PuzzleTooHardError::new(
            level,
            MAX_RSA_CHALLENGE_LEVEL,
        )));
    }

    crypt.solving_init1_challenge = true;
    Ok(Step3Preparation::Solve { level })
}

pub(crate) enum Step3Preparation {
    Ignore,
    Cached(Vec<u8>),
    Solve { level: u32 },
}

fn base64_encode(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::crypto::generate_identity_sync;

    fn make_step3_challenge(level: u32, non_zero_modulus: bool) -> Vec<u8> {
        let mut data = vec![0u8; INIT_TYPE_LEN + 64 + 64 + 4 + 100];
        data[0] = 0x03;
        data[1 + 63] = 0x03; // x = 3
        if non_zero_modulus {
            data[1 + 64 + 63] = 0x11; // n = 17
        }
        data[1 + 128..1 + 128 + 4].copy_from_slice(&level.to_be_bytes());
        data[1 + 132] = 0xaa;
        data
    }

    #[tokio::test]
    async fn repeated_and_distinct_step3_challenges_preserve_alpha_tmp() {
        let mut crypt = Crypt::new(generate_identity_sync(0).expect("level 0 identity"));
        assert_eq!(
            puzzle_of(&crypt),
            PuzzleInfo {
                level: 0,
                duration_ms: 0.0,
            }
        );

        let challenge1 = make_step3_challenge(2, true);
        let first = process_init1_async(&mut crypt, Some(&challenge1), None)
            .await
            .expect("step 4 result")
            .expect("step 4 response");
        let saved_alpha = crypt.alpha().to_vec();
        assert_eq!(saved_alpha.len(), 10);
        assert_eq!(puzzle_of(&crypt).level, 2);
        assert!(puzzle_of(&crypt).duration_ms >= 0.0);

        let repeated = process_init1_async(&mut crypt, Some(&challenge1), None)
            .await
            .expect("cached result")
            .expect("cached step 4 response");
        assert_eq!(repeated, first);
        assert_eq!(crypt.alpha(), saved_alpha.as_slice());

        let challenge2 = make_step3_challenge(3, true);
        let distinct = process_init1_async(&mut crypt, Some(&challenge2), None)
            .await
            .expect("distinct result");
        assert!(distinct.is_none());
        assert_eq!(crypt.alpha(), saved_alpha.as_slice());
        assert_eq!(puzzle_of(&crypt).level, 2);
    }

    #[tokio::test]
    async fn answers_repeated_out_of_order_steps_and_0x7f_regardless_of_state() {
        let mut crypt = Crypt::new(generate_identity_sync(0).expect("level 0 identity"));

        let start = process_init1(&mut crypt, None)
            .expect("start packet")
            .expect("start response");
        assert_eq!(start.len(), INIT_VERSION_LEN + INIT_TYPE_LEN + 4 + 4 + 8);
        assert_eq!(&start[..4], &INIT_VERSION.to_be_bytes());
        assert_eq!(start[4], 0x00);

        let mut step0_pkt = vec![0u8; INIT_STEP_LEN];
        step0_pkt[0] = 0x00;
        step0_pkt[9..13].copy_from_slice(&[0x78, 0x56, 0x34, 0x12]);

        let mut step1_pkt = vec![0u8; INIT_STEP_LEN];
        step1_pkt[0] = 0x01;
        for (idx, b) in step1_pkt[1..].iter_mut().enumerate() {
            *b = (idx as u8) + 1;
        }

        let mut step2_pkt = vec![0u8; INIT_VERSION_LEN + INIT_TYPE_LEN + 16 + 4];
        step2_pkt[0] = 0x02;

        // Step 2 answered first.
        let step3_resp = process_init1(&mut crypt, Some(&step2_pkt))
            .expect("step 2")
            .expect("step 2 response");
        assert_eq!(step3_resp.len(), INIT_TYPE_LEN + 64 + 64 + 4 + 100);
        assert_eq!(step3_resp[0], 0x03);
        assert_eq!(step3_resp[INIT_TYPE_LEN + 64 - 1], 1);
        assert_eq!(step3_resp[INIT_TYPE_LEN + 64 + 64 - 1], 1);
        assert_eq!(
            &step3_resp[INIT_TYPE_LEN + 64 + 64..INIT_TYPE_LEN + 64 + 64 + 4],
            &1u32.to_be_bytes()
        );

        // Older / out-of-order steps 1 and 0 are still answered, matching JS processInit1.
        let step2_resp = process_init1(&mut crypt, Some(&step1_pkt))
            .expect("out-of-order step 1")
            .expect("step 1 response");
        assert_eq!(step2_resp.len(), INIT_VERSION_LEN + INIT_TYPE_LEN + 16 + 4);
        assert_eq!(&step2_resp[..4], &INIT_VERSION.to_be_bytes());
        assert_eq!(step2_resp[4], 0x02);
        assert_eq!(&step2_resp[5..], &step1_pkt[1..21]);

        let step1_resp = process_init1(&mut crypt, Some(&step0_pkt))
            .expect("out-of-order step 0")
            .expect("step 0 response");
        assert_eq!(step1_resp.len(), INIT_TYPE_LEN + 16 + 4);
        assert_eq!(step1_resp[0], 0x01);
        assert_eq!(&step1_resp[17..21], &[0x12, 0x34, 0x56, 0x78]);

        // Repeated steps and 0x7f (any non-empty payload starting with 0x7f) are answered.
        assert_eq!(
            process_init1(&mut crypt, Some(&step0_pkt)).expect("repeated step 0"),
            Some(step1_resp.clone())
        );
        assert_eq!(
            process_init1(&mut crypt, Some(&step1_pkt)).expect("repeated step 1"),
            Some(step2_resp.clone())
        );
        assert_eq!(
            process_init1(&mut crypt, Some(&step2_pkt)).expect("repeated step 2"),
            Some(step3_resp.clone())
        );
        for reset_pkt in [&[0x7f][..], &[0x7f, 0x01, 0x02][..]] {
            let reset_resp = process_init1(&mut crypt, Some(reset_pkt))
                .expect("0x7f reset")
                .expect("0x7f response");
            assert_eq!(reset_resp.len(), start.len());
            assert_eq!(&reset_resp[..4], &INIT_VERSION.to_be_bytes());
            assert_eq!(reset_resp[4], 0x00);
        }

        // After answering a step-3 puzzle, steps 0..=2 and 0x7f are still answered,
        // while step 3 replays the cached answer for the same challenge and ignores distinct ones.
        let challenge = make_step3_challenge(1, true);
        let first_answer = process_init1_async(&mut crypt, Some(&challenge), None)
            .await
            .expect("step 3 result")
            .expect("step 3 answer");
        assert_eq!(
            process_init1(&mut crypt, Some(&step0_pkt)).expect("step 0 after step 3"),
            Some(step1_resp.clone())
        );
        assert_eq!(
            process_init1(&mut crypt, Some(&step1_pkt)).expect("step 1 after step 3"),
            Some(step2_resp.clone())
        );
        assert_eq!(
            process_init1(&mut crypt, Some(&step2_pkt)).expect("step 2 after step 3"),
            Some(step3_resp.clone())
        );
        assert!(
            process_init1(&mut crypt, Some(&[0x7f]))
                .expect("0x7f after step 3")
                .is_some()
        );
        assert_eq!(
            process_init1(&mut crypt, Some(&challenge)).expect("cached challenge"),
            Some(first_answer.clone())
        );
        let other_challenge = make_step3_challenge(2, true);
        assert!(
            process_init1(&mut crypt, Some(&other_challenge))
                .expect("distinct challenge")
                .is_none()
        );

        // Completing crypto init does not short-circuit process_init1 / process_init1_async
        // (callers guard on crypto_init_complete, matching teamspeak-js).
        crypt
            .set_shared_secret(&[1u8; 10], &[2u8; 10], &[3u8; 20])
            .expect("complete crypto init");
        assert!(crypt.crypto_init_complete());

        assert!(
            process_init1(&mut crypt, None)
                .expect("start after init")
                .is_some()
        );
        assert!(
            process_init1(&mut crypt, Some(&[0x7f]))
                .expect("0x7f after init")
                .is_some()
        );
        assert_eq!(
            process_init1(&mut crypt, Some(&step0_pkt)).expect("step 0 after init"),
            Some(step1_resp.clone())
        );
        assert_eq!(
            process_init1(&mut crypt, Some(&step1_pkt)).expect("step 1 after init"),
            Some(step2_resp.clone())
        );
        assert_eq!(
            process_init1(&mut crypt, Some(&step2_pkt)).expect("step 2 after init"),
            Some(step3_resp.clone())
        );
        assert_eq!(
            process_init1(&mut crypt, Some(&challenge)).expect("cached step 3 after init"),
            Some(first_answer.clone())
        );
        assert!(
            process_init1(&mut crypt, Some(&other_challenge))
                .expect("distinct step 3 after init")
                .is_none()
        );

        assert!(
            process_init1_async(&mut crypt, None, None)
                .await
                .expect("async start after init")
                .is_some()
        );
        assert!(
            process_init1_async(&mut crypt, Some(&[0x7f]), None)
                .await
                .expect("async 0x7f after init")
                .is_some()
        );
        assert_eq!(
            process_init1_async(&mut crypt, Some(&step2_pkt), None)
                .await
                .expect("async step 2 after init"),
            Some(step3_resp)
        );
        assert_eq!(
            process_init1_async(&mut crypt, Some(&challenge), None)
                .await
                .expect("async cached step 3 after init"),
            Some(first_answer)
        );
        assert!(
            process_init1_async(&mut crypt, Some(&other_challenge), None)
                .await
                .expect("async distinct step 3 after init")
                .is_none()
        );
    }

    #[tokio::test]
    async fn ignores_malformed_lengths_unknown_steps_and_step3_while_solving() {
        let mut crypt = Crypt::new(generate_identity_sync(0).expect("level 0 identity"));

        for bad in [
            &[][..],
            &[0, 1, 2][..],
            &[1, 1, 2][..],
            &[2, 1, 2][..],
            &[3, 1, 2][..],
            &[4][..],
            &[0x7e][..],
            &[0xff][..],
        ] {
            assert!(
                process_init1(&mut crypt, Some(bad))
                    .expect("malformed sync")
                    .is_none(),
                "expected None for {bad:?}"
            );
            assert!(
                process_init1_async(&mut crypt, Some(bad), None)
                    .await
                    .expect("malformed async")
                    .is_none(),
                "expected None for {bad:?}"
            );
        }

        // While a puzzle solve is in flight, step 3 returns None, while steps 0..=2 and 0x7f still answer.
        crypt.solving_init1_challenge = true;
        let challenge = make_step3_challenge(1, true);
        assert!(
            process_init1(&mut crypt, Some(&challenge))
                .expect("sync step 3 while solving")
                .is_none()
        );
        assert!(
            process_init1_async(&mut crypt, Some(&challenge), None)
                .await
                .expect("async step 3 while solving")
                .is_none()
        );
        let mut step1_pkt = vec![0u8; INIT_STEP_LEN];
        step1_pkt[0] = 0x01;
        assert!(
            process_init1(&mut crypt, Some(&step1_pkt))
                .expect("step 1 while solving")
                .is_some()
        );
        assert!(
            process_init1(&mut crypt, Some(&[0x7f]))
                .expect("0x7f while solving")
                .is_some()
        );
    }

    #[tokio::test]
    async fn handles_empty_slice_and_zero_modulus_without_panic() {
        let mut crypt = Crypt::new(generate_identity_sync(0).expect("level 0 identity"));

        assert!(
            process_init1(&mut crypt, Some(&[]))
                .expect("empty slice")
                .is_none()
        );

        let zero_mod = make_step3_challenge(1, false);
        assert!(matches!(
            process_init1_async(&mut crypt, Some(&zero_mod), None).await,
            Err(Error::Handshake(_))
        ));
        assert!(crypt.alpha().is_empty());
        assert!(crypt.answered_init1_challenge.is_none());
    }

    #[tokio::test]
    async fn rejects_rsa_puzzle_above_max_level_without_solving() {
        let mut crypt = Crypt::new(generate_identity_sync(0).expect("level 0 identity"));
        for level in [MAX_RSA_CHALLENGE_LEVEL + 1, u32::MAX] {
            let too_hard = make_step3_challenge(level, true);
            let err = process_init1_async(&mut crypt, Some(&too_hard), None)
                .await
                .expect_err("over-cap RSA puzzle must return PuzzleTooHardError");
            assert!(matches!(
                err,
                Error::PuzzleTooHard(PuzzleTooHardError {
                    level: got,
                    max_level: MAX_RSA_CHALLENGE_LEVEL,
                }) if got == level
            ));
            assert!(crypt.alpha().is_empty());
            assert!(crypt.answered_init1_challenge.is_none());
        }
    }
}
