//! Reconnection backoff policy and retry classification — mirrors
//! `teamspeak-js/src/core/reconnect.ts` and `teamspeak-js/src/client/reconnect.ts`.

use std::time::Duration;

use crate::core::errors::{Error, ErrorCode};
use crate::core::types::{Reason, ReconnectOptions};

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
/// unset fields inherit [`DEFAULT_BACKOFF_POLICY`], and an unset `max_delay_ms` is automatically
/// raised to `initial_delay_ms` when `initial_delay_ms > DEFAULT_RECONNECT_MAX_DELAY_MS`.
/// Any explicit invalid value fails fast with [`Error::Teamspeak`].
pub fn resolve_backoff_policy(options: &ReconnectOptions) -> Result<BackoffPolicy, Error> {
    let b = options.backoff.unwrap_or_default();
    let max_explicit = b.max_delay_ms.is_some();
    let mut policy = BackoffPolicy {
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

/// Compute the delay before 1-based attempt `attempt` for a validated [`BackoffPolicy`],
/// with `random` supplying the jitter in `[0.0, 1.0]`, mirroring `teamspeak-js`'s `jitteredDelay`.
pub(crate) fn jittered_delay_ms(
    policy: &BackoffPolicy,
    attempt: u32,
    random: impl FnOnce() -> f64,
) -> u64 {
    let exponent = attempt.saturating_sub(1);
    let max_delay = policy.max_delay_ms as f64;
    let raw = (policy.initial_delay_ms as f64) * policy.factor.powf(exponent as f64);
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

/// Compute the backoff delay before 1-based attempt `attempt` with random jitter,
/// mirroring `teamspeak-js`'s `backoffDelay(policy, attempt)`.
pub fn backoff_delay(policy: &BackoffPolicy, attempt: u32) -> Duration {
    Duration::from_millis(jittered_delay_ms(policy, attempt, rand::random::<f64>))
}

/// Default retry decision for automatic reconnection — mirrors `teamspeak-js`'s `defaultClientShouldRetry`.
///
/// Returns `false` for `AlreadyConnected`, `InvalidAddress`, `RemovedError` with reason
/// [`Reason::KickServer`] (`5`) or [`Reason::KickServerBan`] (`6`), and the 5 permanent
/// `ServerError` codes (`3329`, `3331`, `1028`, `781`, `2568`). Returns `true` for all other errors.
pub fn default_client_should_retry(error: &Error) -> bool {
    match error {
        Error::AlreadyConnected | Error::InvalidAddress(_) => false,
        Error::Removed(removed) => !matches!(
            Reason::from_code(removed.reason_id),
            Some(Reason::KickServer | Reason::KickServerBan)
        ),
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
    use crate::core::errors::{
        FileTransferError, InvalidAddressError, PuzzleTooHardError, RemovedError,
    };

    fn policy(overrides: PartialBackoffPolicy) -> BackoffPolicy {
        BackoffPolicy {
            initial_delay_ms: overrides
                .initial_delay_ms
                .unwrap_or(DEFAULT_BACKOFF_POLICY.initial_delay_ms),
            max_delay_ms: overrides
                .max_delay_ms
                .unwrap_or(DEFAULT_BACKOFF_POLICY.max_delay_ms),
            factor: overrides.factor.unwrap_or(DEFAULT_BACKOFF_POLICY.factor),
            jitter: overrides.jitter.unwrap_or(0.0),
            max_attempts: overrides
                .max_attempts
                .unwrap_or(DEFAULT_BACKOFF_POLICY.max_attempts),
        }
    }

    fn opts_with_backoff(backoff: PartialBackoffPolicy) -> ReconnectOptions {
        ReconnectOptions {
            backoff: Some(backoff),
            should_retry: None,
        }
    }

    #[test]
    fn backoff_delay_doubles_from_initial_delay() {
        let p = policy(PartialBackoffPolicy {
            initial_delay_ms: Some(100),
            factor: Some(2.0),
            max_delay_ms: Some(10_000),
            ..PartialBackoffPolicy::default()
        });
        assert_eq!(backoff_delay(&p, 0), Duration::from_millis(100));
        assert_eq!(backoff_delay(&p, 1), Duration::from_millis(100));
        assert_eq!(backoff_delay(&p, 2), Duration::from_millis(200));
        assert_eq!(backoff_delay(&p, 3), Duration::from_millis(400));
        assert_eq!(backoff_delay(&p, 4), Duration::from_millis(800));
    }

    #[test]
    fn backoff_delay_never_exceeds_ceiling() {
        let p = policy(PartialBackoffPolicy {
            initial_delay_ms: Some(1_000),
            factor: Some(2.0),
            max_delay_ms: Some(5_000),
            ..PartialBackoffPolicy::default()
        });
        assert_eq!(backoff_delay(&p, 10), Duration::from_millis(5_000));
        assert_eq!(backoff_delay(&p, 50), Duration::from_millis(5_000));
        assert_eq!(backoff_delay(&p, u32::MAX), Duration::from_millis(5_000));
    }

    #[test]
    fn backoff_delay_is_never_zero_for_minimal_policy() {
        let p = policy(PartialBackoffPolicy {
            initial_delay_ms: Some(1),
            factor: Some(1.0),
            max_delay_ms: Some(1),
            ..PartialBackoffPolicy::default()
        });
        for attempt in 1..=5 {
            assert!(backoff_delay(&p, attempt) > Duration::ZERO);
        }
    }

    #[test]
    fn jittered_delay_keeps_delay_near_target_when_jittered() {
        let p = policy(PartialBackoffPolicy {
            initial_delay_ms: Some(1_000),
            factor: Some(2.0),
            max_delay_ms: Some(60_000),
            jitter: Some(0.2),
            ..PartialBackoffPolicy::default()
        });
        for sample in [0.0, 0.5, 1.0] {
            let delay = jittered_delay_ms(&p, 1, || sample);
            assert!((800..=1_200).contains(&delay));
        }
    }

    #[test]
    fn jittered_delay_keeps_jittered_delay_under_ceiling() {
        let p = policy(PartialBackoffPolicy {
            initial_delay_ms: Some(1_000),
            factor: Some(2.0),
            max_delay_ms: Some(4_000),
            jitter: Some(0.5),
            ..PartialBackoffPolicy::default()
        });
        assert_eq!(jittered_delay_ms(&p, 10, || 1.0), 4_000);
    }

    #[test]
    fn jittered_delay_spreads_peers_rather_than_lockstep() {
        let p = policy(PartialBackoffPolicy {
            initial_delay_ms: Some(1_000),
            jitter: Some(0.5),
            ..PartialBackoffPolicy::default()
        });
        let low = jittered_delay_ms(&p, 1, || 0.0);
        let high = jittered_delay_ms(&p, 1, || 1.0);
        assert_ne!(low, high);
    }

    #[test]
    fn jittered_delay_disables_jitter_when_non_positive() {
        let p = policy(PartialBackoffPolicy {
            initial_delay_ms: Some(1_000),
            jitter: Some(-1.0),
            ..PartialBackoffPolicy::default()
        });
        assert_eq!(jittered_delay_ms(&p, 1, || 1.0), 1_000);
        assert_eq!(jittered_delay_ms(&p, 1, || 0.0), 1_000);
    }

    #[test]
    fn default_backoff_policy_matches_js_defaults() {
        assert_eq!(
            DEFAULT_BACKOFF_POLICY,
            BackoffPolicy {
                initial_delay_ms: 1_000,
                max_delay_ms: 60_000,
                factor: 2.0,
                jitter: 0.2,
                max_attempts: 0,
            }
        );
        assert_eq!(BackoffPolicy::default(), DEFAULT_BACKOFF_POLICY);
    }

    #[test]
    fn resolve_backoff_policy_applies_overrides_over_defaults() {
        let resolved = resolve_backoff_policy(&opts_with_backoff(PartialBackoffPolicy {
            initial_delay_ms: Some(5_000),
            ..PartialBackoffPolicy::default()
        }))
        .expect("valid partial backoff policy must resolve");
        assert_eq!(resolved.initial_delay_ms, 5_000);
        assert_eq!(resolved.max_delay_ms, DEFAULT_BACKOFF_POLICY.max_delay_ms);
        assert_eq!(resolved.factor, DEFAULT_BACKOFF_POLICY.factor);
        assert_eq!(resolved.jitter, DEFAULT_BACKOFF_POLICY.jitter);
        assert_eq!(resolved.max_attempts, DEFAULT_BACKOFF_POLICY.max_attempts);
    }

    #[test]
    fn resolve_backoff_policy_refuses_invalid_values() {
        let refused: [(&str, PartialBackoffPolicy); 13] = [
            (
                "a zero initial delay",
                PartialBackoffPolicy {
                    initial_delay_ms: Some(0),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "a zero maximum delay",
                PartialBackoffPolicy {
                    max_delay_ms: Some(0),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "a maximum below the initial delay",
                PartialBackoffPolicy {
                    initial_delay_ms: Some(500),
                    max_delay_ms: Some(100),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "an explicit maximum below a larger initial delay",
                PartialBackoffPolicy {
                    initial_delay_ms: Some(90_000),
                    max_delay_ms: Some(60_000),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "a NaN factor",
                PartialBackoffPolicy {
                    factor: Some(f64::NAN),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "an infinite factor",
                PartialBackoffPolicy {
                    factor: Some(f64::INFINITY),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "a negative infinite factor",
                PartialBackoffPolicy {
                    factor: Some(f64::NEG_INFINITY),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "a negative factor",
                PartialBackoffPolicy {
                    factor: Some(-1.0),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "a factor that shrinks the delay",
                PartialBackoffPolicy {
                    factor: Some(0.5),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "a zero factor",
                PartialBackoffPolicy {
                    factor: Some(0.0),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "a NaN jitter",
                PartialBackoffPolicy {
                    jitter: Some(f64::NAN),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "an infinite jitter",
                PartialBackoffPolicy {
                    jitter: Some(f64::INFINITY),
                    ..PartialBackoffPolicy::default()
                },
            ),
            (
                "a jitter above 1",
                PartialBackoffPolicy {
                    jitter: Some(1.5),
                    ..PartialBackoffPolicy::default()
                },
            ),
        ];

        for (label, backoff) in refused {
            let opts = opts_with_backoff(backoff);
            assert!(
                resolve_backoff_policy(&opts).is_err(),
                "expected resolve_backoff_policy to refuse {label}"
            );
        }

        let neg_inf_jitter = opts_with_backoff(PartialBackoffPolicy {
            jitter: Some(f64::NEG_INFINITY),
            ..PartialBackoffPolicy::default()
        });
        assert!(resolve_backoff_policy(&neg_inf_jitter).is_err());
    }

    #[test]
    fn resolve_backoff_policy_accepts_edges_and_keeps_unset_defaults() {
        let minimal = resolve_backoff_policy(&opts_with_backoff(PartialBackoffPolicy {
            initial_delay_ms: Some(1),
            max_delay_ms: Some(1),
            factor: Some(1.0),
            jitter: Some(0.0),
            max_attempts: Some(0),
        }))
        .expect("edge values must be accepted");
        assert_eq!(
            minimal,
            BackoffPolicy {
                initial_delay_ms: 1,
                max_delay_ms: 1,
                factor: 1.0,
                jitter: 0.0,
                max_attempts: 0,
            }
        );

        let neg_jitter = resolve_backoff_policy(&opts_with_backoff(PartialBackoffPolicy {
            jitter: Some(-1.0),
            max_delay_ms: None,
            ..PartialBackoffPolicy::default()
        }))
        .expect("negative jitter must be accepted");
        assert_eq!(neg_jitter.jitter, -1.0);
        assert_eq!(neg_jitter.max_delay_ms, DEFAULT_BACKOFF_POLICY.max_delay_ms);

        let max_jitter = resolve_backoff_policy(&opts_with_backoff(PartialBackoffPolicy {
            jitter: Some(1.0),
            ..PartialBackoffPolicy::default()
        }))
        .expect("jitter of 1.0 must be accepted");
        assert_eq!(max_jitter.jitter, 1.0);

        let empty = resolve_backoff_policy(&ReconnectOptions::default())
            .expect("empty ReconnectOptions must resolve to defaults");
        assert_eq!(empty, DEFAULT_BACKOFF_POLICY);
    }

    #[test]
    fn resolve_backoff_policy_raises_unset_ceiling_to_larger_initial_delay() {
        let resolved = resolve_backoff_policy(&opts_with_backoff(PartialBackoffPolicy {
            initial_delay_ms: Some(120_000),
            ..PartialBackoffPolicy::default()
        }))
        .expect("unset max_delay_ms must be raised to initial_delay_ms");
        assert_eq!(resolved.initial_delay_ms, 120_000);
        assert_eq!(resolved.max_delay_ms, 120_000);
    }

    #[test]
    fn default_client_should_retry_treats_bans_as_permanent() {
        let server_err = |code: u32, msg: &str| Error::ServerError {
            code,
            server_message: msg.to_string(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        };

        assert!(!default_client_should_retry(&server_err(
            3329,
            "connection failed, you are banned"
        )));
        assert!(!default_client_should_retry(&server_err(3331, "flood ban")));
    }

    #[test]
    fn default_client_should_retry_treats_password_and_permission_refusals_as_permanent() {
        let server_err = |code: u32, msg: &str| Error::ServerError {
            code,
            server_message: msg.to_string(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        };

        assert!(!default_client_should_retry(&server_err(
            1028,
            "invalid server password"
        )));
        assert!(!default_client_should_retry(&server_err(
            781,
            "invalid channel password"
        )));
        assert!(!default_client_should_retry(&server_err(
            2568,
            "insufficient client permissions"
        )));
        assert!(default_client_should_retry(&server_err(
            1029,
            "deployment active"
        )));
    }

    #[test]
    fn default_client_should_retry_retries_unrecognised_server_and_transport_errors() {
        let server_err = |code: u32, msg: &str| Error::ServerError {
            code,
            server_message: msg.to_string(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        };

        assert!(default_client_should_retry(&server_err(
            521,
            "too many clones already connected"
        )));
        assert!(default_client_should_retry(&server_err(
            9999,
            "something else"
        )));

        assert!(default_client_should_retry(&Error::Teamspeak(
            "read ECONNRESET".into()
        )));
        assert!(default_client_should_retry(&Error::Teamspeak(
            "connection closed".into()
        )));
        assert!(default_client_should_retry(&Error::ConnectionTimeout));
        assert!(default_client_should_retry(&Error::ConnectionStalled));
        assert!(default_client_should_retry(&Error::FileTransfer(
            FileTransferError::new("connection timeout")
        )));
        assert!(default_client_should_retry(&Error::PuzzleTooHard(
            PuzzleTooHardError::new(5_000_000, 4_000_000)
        )));
    }

    #[test]
    fn default_client_should_retry_handles_client_and_removed_errors() {
        assert!(!default_client_should_retry(&Error::AlreadyConnected));
        assert!(!default_client_should_retry(&Error::InvalidAddress(
            InvalidAddressError::new("x:0", "bad port")
        )));
        assert!(!default_client_should_retry(&Error::Removed(
            RemovedError::new(
                Reason::KickServer as i32,
                "kicked".into(),
                "Mod".into(),
                None
            )
        )));
        assert!(!default_client_should_retry(&Error::Removed(
            RemovedError::new(
                Reason::KickServerBan as i32,
                "banned".into(),
                "Admin".into(),
                Some(60_000)
            )
        )));
        assert!(default_client_should_retry(&Error::Removed(
            RemovedError::new(
                Reason::ServerStop as i32,
                "server stopped".into(),
                String::new(),
                None
            )
        )));
        assert!(default_client_should_retry(&Error::Removed(
            RemovedError::new(
                Reason::ServerShutdown as i32,
                "server shutdown".into(),
                String::new(),
                None
            )
        )));
    }
}
