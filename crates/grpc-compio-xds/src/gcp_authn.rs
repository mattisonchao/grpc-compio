//! The GCP authentication filter's state (gRFC A83): the call credentials
//! it keeps for each audience, least recently used first out.
//!
//! The filter itself, which attaches the credentials to calls, needs the
//! identity-token credentials of grpc-compio-google (#76) and comes with
//! them.
#![cfg_attr(not(test), allow(dead_code))]

use std::collections::VecDeque;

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
    pub(crate) fn audiences(&self) -> impl Iterator<Item = &str> {
        self.entries.iter().map(|(a, _)| a.as_str())
    }
}

#[cfg(test)]
mod tests;
