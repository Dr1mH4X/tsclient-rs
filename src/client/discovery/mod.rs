//! Server address discovery (SRV, TSDNS, nickname lookup, direct).
//!
//! Mirrors `teamspeak-js/src/client/discovery/`.

pub mod resolver;
#[cfg(test)]
mod tests;

pub use resolver::{
    MAX_DISCOVERY_RESPONSE, RESOLVE_BUDGET_MS, Resolver, ResolverOptions, SrvLookupFn, SrvRecord,
    lookup_tsdns, lookup_tsdns as lookupTSDNS, lookup_tsdns_all, normalize_tsdns_entries,
    order_srv_records,
};
