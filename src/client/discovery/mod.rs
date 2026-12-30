//! Server address discovery (SRV, TSDNS, nickname lookup, direct).
//!
//! Mirrors `teamspeak-js/src/client/discovery/`.

pub mod resolver;
#[cfg(test)]
mod tests;

pub use resolver::{Resolver, ResolverOptions, SrvLookupFn, SrvRecord, lookup_tsdns};
