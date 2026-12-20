//! The GCP authentication filter (gRFC A83): for each call to a cluster
//! whose metadata names an audience under the filter's instance name, it
//! attaches identity-token credentials for that audience, which the
//! channel asks once the call has a (secure) connection.
//!
//! Each filter instance keeps its credentials by audience, least recently
//! used first out, and keeps them across configuration updates: A83's
//! "blackboard", here [`GcpAuthnState`], one per resolver.
#![cfg_attr(not(any(test, feature = "gcp-authn")), allow(dead_code))]

#[cfg(feature = "gcp-authn")]
pub(crate) use self::filter::{GcpAuthnFilter, GcpAuthnState};
use std::collections::VecDeque;

#[cfg(feature = "gcp-authn")]
mod filter;

/// Credentials by audience, at most `max_size` of them: C++'s
/// `CallCredentialsCache`. Using an entry makes it the most recently used;
/// adding one past the limit drops the least recently used.
#[derive(Debug)]
pub(crate) struct AudienceCache<V> {
    max_size: usize,
    /// Most recently used first.
    entries: VecDeque<(String, V)>,
}

impl<V: Clone> AudienceCache<V> {
    /// An empty cache of at most `max_size` entries (at least one).
    pub(crate) fn new(max_size: u64) -> Self {
        AudienceCache {
            max_size: Self::limit(max_size),
            entries: VecDeque::new(),
        }
    }

    fn limit(max_size: u64) -> usize {
        usize::try_from(max_size).unwrap_or(usize::MAX).max(1)
    }

    /// The credentials for `audience`, made by `make` if the cache has none.
    pub(crate) fn get_or_insert_with(&mut self, audience: &str, make: impl FnOnce(&str) -> V) -> V {
        if let Some(i) = self.entries.iter().position(|(a, _)| a == audience) {
            let entry = self.entries.remove(i).expect("the index was just found");
            let value = entry.1.clone();
            self.entries.push_front(entry);
            return value;
        }
        let value = make(audience);
        self.entries
            .push_front((audience.to_owned(), value.clone()));
        self.entries.truncate(self.max_size);
        value
    }

    /// Changes the limit, as a config update does (C++ `SetMaxSize`),
    /// dropping the least recently used entries past it.
    pub(crate) fn set_max_size(&mut self, max_size: u64) {
        self.max_size = Self::limit(max_size);
        self.entries.truncate(self.max_size);
    }

    /// The audiences, most recently used first.
    #[cfg(test)]
    pub(crate) fn audiences(&self) -> impl Iterator<Item = &str> {
        self.entries.iter().map(|(a, _)| a.as_str())
    }
}

#[cfg(test)]
mod tests;
