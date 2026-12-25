//! Reconnection backoff policy and retry classification — mirrors
//! `teamspeak-js/src/core/reconnect.ts` and `teamspeak-js/src/client/reconnect.ts`.

use std::time::Duration;

use crate::errors::{Error, ErrorCode};
use crate::types::ReconnectOptions;

/// Default delay before the first retry attempt (1 second).
pub const DEFAULT_RECONNECT_INITIAL_DELAY_MS: u64 = 1_000;
/// Default ceiling for exponential backoff delay (60 seconds).
pub const DEFAULT_RECONNECT_MAX_DELAY_MS: u64 = 60_000;
/// Default exponential backoff multiplier.
pub const DEFAULT_RECONNECT_FACTOR: f64 = 2.0;
/// Default jitter fraction (20%).
pub const DEFAULT_RECONNECT_JITTER: f64 = 0.2;
/// Default attempt limit (`0` means unlimited).
pub const DEFAULT_RECONNECT_MAX_ATTEMPTS: u32 = 0;

/// Validate a [`ReconnectOptions`] policy before starting a connection.
///
/// Mirrors `teamspeak-js`'s `resolveBackoffPolicy`: rejects a zero initial/max delay,
/// `max_delay_ms < initial_delay_ms`, non-finite or `< 1.0` factor, and non-finite or `> 1.0` jitter.
pub fn validate_reconnect_options(options: &ReconnectOptions) -> Result<(), Error> {
    if options.initial_delay_ms == 0 {
        return Err(Error::Teamspeak(
            "the backoff's initial_delay_ms must be greater than 0".to_string(),
        ));
    }
    if options.max_delay_ms == 0 {
        return Err(Error::Teamspeak(
            "the backoff's max_delay_ms must be greater than 0".to_string(),
        ));
    }
    if options.max_delay_ms < options.initial_delay_ms {
        return Err(Error::Teamspeak(format!(
            "max_delay_ms ({}) is below initial_delay_ms ({})",
            options.max_delay_ms, options.initial_delay_ms
        )));
    }
    if !options.factor.is_finite() || options.factor < 1.0 {
        return Err(Error::Teamspeak(format!(
            "the backoff's factor must be a finite number from 1 up, not {}",
            options.factor
        )));
    }
    if !options.jitter.is_finite() || options.jitter > 1.0 {
        return Err(Error::Teamspeak(format!(
            "the backoff's jitter must be a finite number up to 1, not {}",
            options.jitter
        )));
    }
    Ok(())
}

/// Compute the delay before 1-based attempt `attempt`, with `random` supplying a `[0.0, 1.0]` sample.
pub(crate) fn jittered_delay_ms(
    options: &ReconnectOptions,
    attempt: u32,
    random: impl FnOnce() -> f64,
) -> u64 {
    let exponent = attempt.saturating_sub(1).min(1024) as i32;
    let max_delay = options.max_delay_ms as f64;
    let raw = (options.initial_delay_ms as f64) * options.factor.powi(exponent);
    let capped = if raw.is_finite() {
        raw.min(max_delay)
    } else {
        max_delay
    };

    if options.jitter <= 0.0 {
        return capped.round() as u64;
    }

    let spread = capped * options.jitter.min(1.0);
    let sample = random().clamp(0.0, 1.0);
    let delay = capped + (sample * 2.0 - 1.0) * spread;
    delay.clamp(0.0, max_delay).round() as u64
}

/// Compute the backoff delay before 1-based attempt `attempt` with random jitter.
pub fn backoff_delay(options: &ReconnectOptions, attempt: u32) -> Duration {
    Duration::from_millis(jittered_delay_ms(options, attempt, rand::random::<f64>))
}

/// Default retry decision for automatic reconnection — mirrors `teamspeak-js`'s `defaultClientShouldRetry`.
///
/// Returns `true` for transient network/transport failures (`ConnectionTimeout`, `ConnectionStalled`,
/// IO/DNS errors, server stops/shutdowns, and transient server errors like `521` too many clones).
/// Returns `false` for permanent refusals (`AlreadyConnected`, `InvalidAddress`, `PuzzleTooHard`,
/// `InvalidIdentity`, server kicks/bans `RemovedError` with reason 5 or 6, and permanent server
/// errors `ConnectFailedBanned`, `BanFlooding`, `ServerInvalidPassword`, `ChannelInvalidPassword`,
/// `PermissionsClientInsufficient`).
pub fn default_client_should_retry(error: &Error) -> bool {
    match error {
        Error::AlreadyConnected
        | Error::InvalidAddress(_)
        | Error::PuzzleTooHard(_)
        | Error::InvalidIdentity(_) => false,
        Error::Removed(removed) => removed.reason_id != 5 && removed.reason_id != 6,
        Error::ServerError { .. } => !matches!(
            error.error_code(),
            Some(
                ErrorCode::ConnectFailedBanned
                    | ErrorCode::BanFlooding
                    | ErrorCode::ServerInvalidPassword
                    | ErrorCode::ChannelInvalidPassword
                    | ErrorCode::PermissionsClientInsufficient
            )
        ),
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::{InvalidAddressError, PuzzleTooHardError, RemovedError};

    fn policy(
        initial_delay_ms: u64,
        max_delay_ms: u64,
        factor: f64,
        jitter: f64,
    ) -> ReconnectOptions {
        ReconnectOptions {
            initial_delay_ms,
            max_delay_ms,
            factor,
            jitter,
            max_attempts: 0,
            should_retry: None,
        }
    }

    #[test]
    fn backoff_delay_doubles_caps_and_applies_bounded_jitter() {
        let p = policy(100, 10_000, 2.0, 0.0);
        assert_eq!(backoff_delay(&p, 1), Duration::from_millis(100));
        assert_eq!(backoff_delay(&p, 2), Duration::from_millis(200));
        assert_eq!(backoff_delay(&p, 3), Duration::from_millis(400));
        assert_eq!(backoff_delay(&p, 4), Duration::from_millis(800));

        let capped = policy(1_000, 5_000, 2.0, 0.0);
        assert_eq!(backoff_delay(&capped, 10), Duration::from_millis(5_000));
        assert_eq!(backoff_delay(&capped, 50), Duration::from_millis(5_000));
        assert_eq!(
            backoff_delay(&capped, u32::MAX),
            Duration::from_millis(5_000)
        );

        let minimal = policy(1, 1, 1.0, 0.0);
        for attempt in 1..=5 {
            assert!(backoff_delay(&minimal, attempt) > Duration::ZERO);
        }

        let jittered = policy(1_000, 60_000, 2.0, 0.2);
        for sample in [0.0, 0.5, 1.0] {
            let ms = jittered_delay_ms(&jittered, 1, || sample);
            assert!((800..=1_200).contains(&ms));
        }

        let ceiling_jitter = policy(1_000, 4_000, 2.0, 0.5);
        assert_eq!(jittered_delay_ms(&ceiling_jitter, 10, || 1.0), 4_000);

        let spread = policy(1_000, 60_000, 2.0, 0.5);
        let low = jittered_delay_ms(&spread, 1, || 0.0);
        let high = jittered_delay_ms(&spread, 1, || 1.0);
        assert_ne!(low, high);
    }

    #[test]
    fn validate_reconnect_options_rejects_invalid_and_accepts_edges() {
        let invalid = [
            policy(0, 1_000, 2.0, 0.0),
            policy(1_000, 0, 2.0, 0.0),
            policy(500, 100, 2.0, 0.0),
            policy(100, 1_000, f64::NAN, 0.0),
            policy(100, 1_000, f64::INFINITY, 0.0),
            policy(100, 1_000, 0.5, 0.0),
            policy(100, 1_000, 0.0, 0.0),
            policy(100, 1_000, 2.0, f64::NAN),
            policy(100, 1_000, 2.0, 1.5),
        ];
        for bad in invalid {
            assert!(
                validate_reconnect_options(&bad).is_err(),
                "expected invalid policy to fail: {bad:?}"
            );
        }

        assert!(validate_reconnect_options(&ReconnectOptions::default()).is_ok());
        assert!(validate_reconnect_options(&policy(1, 1, 1.0, 0.0)).is_ok());
        assert!(validate_reconnect_options(&policy(1, 1, 1.0, -1.0)).is_ok());
        assert!(validate_reconnect_options(&policy(1, 1, 1.0, 1.0)).is_ok());
    }

    #[test]
    fn default_client_should_retry_classifies_permanent_and_transient_errors() {
        let server_err = |id: &str, msg: &str| Error::ServerError {
            id: id.to_string(),
            server_message: msg.to_string(),
            extra_message: None,
        };

        // Permanent server refusals.
        assert!(!default_client_should_retry(&server_err(
            "3329",
            "connection failed, you are banned"
        )));
        assert!(!default_client_should_retry(&server_err(
            "3331",
            "flood ban"
        )));
        assert!(!default_client_should_retry(&server_err(
            "1028",
            "invalid server password"
        )));
        assert!(!default_client_should_retry(&server_err(
            "781",
            "invalid channel password"
        )));
        assert!(!default_client_should_retry(&server_err(
            "2568",
            "insufficient client permissions"
        )));

        // Transient or unrecognized server errors are retried.
        assert!(default_client_should_retry(&server_err(
            "521",
            "too many clones already connected"
        )));
        assert!(default_client_should_retry(&server_err(
            "1029",
            "deployment active"
        )));
        assert!(default_client_should_retry(&server_err(
            "9999",
            "something else"
        )));

        // Permanent client/handshake/removal errors.
        assert!(!default_client_should_retry(&Error::AlreadyConnected));
        assert!(!default_client_should_retry(&Error::InvalidAddress(
            InvalidAddressError::new("x:0", "bad port")
        )));
        assert!(!default_client_should_retry(&Error::PuzzleTooHard(
            PuzzleTooHardError::new(5_000_000, 4_000_000)
        )));
        assert!(!default_client_should_retry(&Error::Removed(
            RemovedError::new(5, "kicked".into(), "Mod".into(), None)
        )));
        assert!(!default_client_should_retry(&Error::Removed(
            RemovedError::new(6, "banned".into(), "Admin".into(), Some(60_000))
        )));

        // Server stop / shutdown removals and transport failures are retried.
        assert!(default_client_should_retry(&Error::Removed(
            RemovedError::new(7, "server stopped".into(), String::new(), None)
        )));
        assert!(default_client_should_retry(&Error::Removed(
            RemovedError::new(11, "server shutdown".into(), String::new(), None)
        )));
        assert!(default_client_should_retry(&Error::ConnectionTimeout));
        assert!(default_client_should_retry(&Error::ConnectionStalled));
        assert!(default_client_should_retry(&Error::Teamspeak(
            "socket recv error: ECONNRESET".into()
        )));
        assert!(default_client_should_retry(&Error::FileTransfer(
            "connection timeout".into()
        )));
    }
}
