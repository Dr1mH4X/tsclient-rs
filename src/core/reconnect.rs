//! Reconnection backoff policy and retry classification — mirrors
//! `teamspeak-js/src/core/reconnect.ts` and `teamspeak-js/src/client/reconnect.ts`.

use std::time::Duration;

use crate::core::errors::{Error, ErrorCode};
use crate::core::types::ReconnectOptions;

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

/// Exponential backoff schedule, mirroring `teamspeak-js`'s `BackoffPolicy`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BackoffPolicy {
    pub initial_delay_ms: u64,
    pub max_delay_ms: u64,
    pub factor: f64,
    pub jitter: f64,
    pub max_attempts: u32,
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        DEFAULT_BACKOFF_POLICY
    }
}

/// One second, doubling, capped at a minute, with 20% jitter, never giving up.
pub const DEFAULT_BACKOFF_POLICY: BackoffPolicy = BackoffPolicy {
    initial_delay_ms: DEFAULT_RECONNECT_INITIAL_DELAY_MS,
    max_delay_ms: DEFAULT_RECONNECT_MAX_DELAY_MS,
    factor: DEFAULT_RECONNECT_FACTOR,
    jitter: DEFAULT_RECONNECT_JITTER,
    max_attempts: DEFAULT_RECONNECT_MAX_ATTEMPTS,
};

/// Partial override of [`BackoffPolicy`] (fields left `None` keep [`DEFAULT_BACKOFF_POLICY`]).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PartialBackoffPolicy {
    pub initial_delay_ms: Option<u64>,
    pub max_delay_ms: Option<u64>,
    pub factor: Option<f64>,
    pub jitter: Option<f64>,
    pub max_attempts: Option<u32>,
}

/// Resolve and validate a [`ReconnectOptions`] into a concrete [`BackoffPolicy`].
///
/// Mirrors `teamspeak-js`'s `resolveBackoffPolicy`:
/// - When nested `options.backoff` is supplied, unset fields inherit [`DEFAULT_BACKOFF_POLICY`],
///   and an unset `max_delay_ms` is automatically raised to `initial_delay_ms` when
///   `initial_delay_ms > DEFAULT_RECONNECT_MAX_DELAY_MS`.
/// - When `options.backoff` is `None`, the flat fields on [`ReconnectOptions`] are validated.
pub fn resolve_backoff_policy(options: &ReconnectOptions) -> Result<BackoffPolicy, Error> {
    let (mut policy, max_explicit) = if let Some(b) = options.backoff {
        (
            BackoffPolicy {
                initial_delay_ms: b
                    .initial_delay_ms
                    .unwrap_or(DEFAULT_BACKOFF_POLICY.initial_delay_ms),
                max_delay_ms: b
                    .max_delay_ms
                    .unwrap_or(DEFAULT_BACKOFF_POLICY.max_delay_ms),
                factor: b.factor.unwrap_or(DEFAULT_BACKOFF_POLICY.factor),
                jitter: b.jitter.unwrap_or(DEFAULT_BACKOFF_POLICY.jitter),
                max_attempts: b
                    .max_attempts
                    .unwrap_or(DEFAULT_BACKOFF_POLICY.max_attempts),
            },
            b.max_delay_ms.is_some(),
        )
    } else {
        (
            BackoffPolicy {
                initial_delay_ms: options.initial_delay_ms,
                max_delay_ms: options.max_delay_ms,
                factor: options.factor,
                jitter: options.jitter,
                max_attempts: options.max_attempts,
            },
            true,
        )
    };

    if policy.initial_delay_ms == 0 {
        return Err(Error::Teamspeak(
            "the backoff's initialDelayMs is a number of milliseconds above 0, not 0".to_string(),
        ));
    }
    if policy.max_delay_ms == 0 {
        return Err(Error::Teamspeak(
            "the backoff's maxDelayMs is a number of milliseconds above 0, not 0".to_string(),
        ));
    }
    if !policy.factor.is_finite() || policy.factor < 1.0 {
        return Err(Error::Teamspeak(format!(
            "the backoff's factor is a number from 1 up, not {}",
            policy.factor
        )));
    }
    if !policy.jitter.is_finite() || policy.jitter > 1.0 {
        return Err(Error::Teamspeak(format!(
            "the backoff's jitter is a number up to 1, not {}",
            policy.jitter
        )));
    }
    if policy.max_delay_ms < policy.initial_delay_ms {
        if max_explicit {
            return Err(Error::Teamspeak(format!(
                "maxDelayMs ({}) is below initialDelayMs ({})",
                policy.max_delay_ms, policy.initial_delay_ms
            )));
        }
        policy.max_delay_ms = policy.initial_delay_ms;
    }
    Ok(policy)
}

/// Validate a [`ReconnectOptions`] policy before starting a connection.
pub fn validate_reconnect_options(options: &ReconnectOptions) -> Result<(), Error> {
    resolve_backoff_policy(options).map(|_| ())
}

/// Compute the delay before 1-based attempt `attempt` for a [`BackoffPolicy`], with `random` in `[0.0, 1.0]`.
pub(crate) fn jittered_policy_delay_ms(
    policy: &BackoffPolicy,
    attempt: u32,
    random: impl FnOnce() -> f64,
) -> u64 {
    let exponent = attempt.saturating_sub(1).min(1024) as i32;
    let max_delay = policy.max_delay_ms as f64;
    let raw = (policy.initial_delay_ms as f64) * policy.factor.powi(exponent);
    let capped = if raw.is_finite() {
        raw.min(max_delay)
    } else {
        max_delay
    };

    if policy.jitter <= 0.0 {
        return capped.round() as u64;
    }

    let spread = capped * policy.jitter.min(1.0);
    let sample = random().clamp(0.0, 1.0);
    let delay = capped + (sample * 2.0 - 1.0) * spread;
    delay.clamp(0.0, max_delay).round() as u64
}

/// Compute the delay before 1-based attempt `attempt` for [`ReconnectOptions`].
pub(crate) fn jittered_delay_ms(
    options: &ReconnectOptions,
    attempt: u32,
    random: impl FnOnce() -> f64,
) -> u64 {
    let policy = resolve_backoff_policy(options).unwrap_or(BackoffPolicy {
        initial_delay_ms: options.initial_delay_ms,
        max_delay_ms: options.max_delay_ms,
        factor: options.factor,
        jitter: options.jitter,
        max_attempts: options.max_attempts,
    });
    jittered_policy_delay_ms(&policy, attempt, random)
}

/// Compute the backoff delay before 1-based attempt `attempt` with random jitter.
pub fn backoff_delay(options: &ReconnectOptions, attempt: u32) -> Duration {
    Duration::from_millis(jittered_delay_ms(options, attempt, rand::random::<f64>))
}

/// Compute the backoff delay before 1-based attempt `attempt` directly from a [`BackoffPolicy`].
pub fn backoff_delay_for_policy(policy: &BackoffPolicy, attempt: u32) -> Duration {
    Duration::from_millis(jittered_policy_delay_ms(
        policy,
        attempt,
        rand::random::<f64>,
    ))
}

/// Default retry decision for automatic reconnection — mirrors `teamspeak-js`'s `defaultClientShouldRetry`.
///
/// Returns `false` for `AlreadyConnected`, `InvalidAddress`, `RemovedError` with reason `5`
/// (`KickServer`) or `6` (`KickServerBan`), and the 5 permanent `ServerError` codes
/// (`3329`, `3331`, `1028`, `781`, `2568`). Returns `true` for all other errors.
pub fn default_client_should_retry(error: &Error) -> bool {
    match error {
        Error::AlreadyConnected | Error::InvalidAddress(_) => false,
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
    use crate::core::errors::{InvalidAddressError, PuzzleTooHardError, RemovedError};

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
            backoff: None,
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
    fn resolve_backoff_policy_auto_raises_unset_max_delay() {
        let opts = ReconnectOptions {
            backoff: Some(PartialBackoffPolicy {
                initial_delay_ms: Some(90_000),
                ..PartialBackoffPolicy::default()
            }),
            ..ReconnectOptions::default()
        };
        let resolved = resolve_backoff_policy(&opts).unwrap();
        assert_eq!(resolved.initial_delay_ms, 90_000);
        assert_eq!(resolved.max_delay_ms, 90_000);

        let explicit_low = ReconnectOptions {
            backoff: Some(PartialBackoffPolicy {
                initial_delay_ms: Some(90_000),
                max_delay_ms: Some(60_000),
                ..PartialBackoffPolicy::default()
            }),
            ..ReconnectOptions::default()
        };
        assert!(resolve_backoff_policy(&explicit_low).is_err());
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
            failed_permission_id: None,
            failed_permission: None,
        };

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

        assert!(!default_client_should_retry(&Error::AlreadyConnected));
        assert!(!default_client_should_retry(&Error::InvalidAddress(
            InvalidAddressError::new("x:0", "bad port")
        )));
        // Matches JS `defaultClientShouldRetry`: PuzzleTooHard is retried.
        assert!(default_client_should_retry(&Error::PuzzleTooHard(
            PuzzleTooHardError::new(5_000_000, 4_000_000)
        )));
        assert!(!default_client_should_retry(&Error::Removed(
            RemovedError::new(5, "kicked".into(), "Mod".into(), None)
        )));
        assert!(!default_client_should_retry(&Error::Removed(
            RemovedError::new(6, "banned".into(), "Admin".into(), Some(60_000))
        )));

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
