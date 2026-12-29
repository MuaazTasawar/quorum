//! The keys and values held in memory: fast, and limited by how much there is of it.

use crate::listing::{self, Listing, Page, Stored};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::sync::Arc;

#[derive(Debug, Default, Clone)]
pub(crate) struct MemoryData {
    /// In key order, so that keys can be listed by prefix.
    pub(crate) data: Arc<BTreeMap<String, Stored>>,
    /// While frozen: the keys written (`Some`) or deleted (`None`) since.
    changes: Option<BTreeMap<String, Option<Stored>>>,
    /// Every key that expires, soonest first. Follows from the data, so it is not in snapshots.
    expiring: BTreeSet<(u64, String)>,
}

impl MemoryData {
    pub(crate) fn new(data: BTreeMap<String, Stored>) -> Self {
        let expiring = data
            .iter()
            .filter(|(_, stored)| stored.expires_at_ms > 0)
            .map(|(key, stored)| (stored.expires_at_ms, key.clone()))
            .collect();
        Self {
            data: Arc::new(data),
            changes: None,
            expiring,
        }
    }

    /// The data as it is now, which later writes leave alone until [`thaw`](Self::thaw).
    pub(crate) fn freeze(&mut self) -> Arc<BTreeMap<String, Stored>> {
        self.thaw();
        self.changes = Some(BTreeMap::new());
        self.data.clone()
    }

    pub(crate) fn thaw(&mut self) {
        let Some(changes) = self.changes.take() else {
            return;
        };
        if changes.is_empty() {
            return;
        }
        let data = Arc::make_mut(&mut self.data);
        for (key, value) in changes {
            match value {
                Some(value) => data.insert(key, value),
                None => data.remove(&key),
            };
        }
    }

    pub(crate) fn is_frozen(&self) -> bool {
        self.changes.is_some()
    }

    /// Everything, with what was written since a freeze folded in.
    pub(crate) fn whole(&self) -> Arc<BTreeMap<String, Stored>> {
        let mut whole = self.clone();
        whole.thaw();
        whole.data
    }

    /// Sets or deletes a key and returns the value it held before.
    pub(crate) fn write(&mut self, key: &str, written: Option<Stored>) -> Option<Vec<u8>> {
        let expires_at_ms = written.as_ref().map_or(0, |stored| stored.expires_at_ms);
        if expires_at_ms > 0 {
            self.expiring.insert((expires_at_ms, key.to_string()));
        }
        let previous = if let Some(changes) = &mut self.changes {
            match changes.insert(key.to_string(), written) {
                Some(previous) => previous,
                None => self.data.get(key).cloned(),
            }
        } else {
            let data = Arc::make_mut(&mut self.data);
            match written {
                Some(written) => data.insert(key.to_string(), written),
                None => data.remove(key),
            }
        };
        let previous = previous?;
        if previous.expires_at_ms > 0 && previous.expires_at_ms != expires_at_ms {
            self.expiring
                .remove(&(previous.expires_at_ms, key.to_string()));
        }
        Some(previous.value)
    }

    pub(crate) fn get(&self, key: &str) -> Option<&Vec<u8>> {
        let stored = match self.changes.as_ref().and_then(|c| c.get(key)) {
            Some(changed) => changed.as_ref(),
            None => self.data.get(key),
        };
        stored.map(|stored| &stored.value)
    }

    pub(crate) fn list(&self, listing: &Listing) -> Page {
        let range = listing.range();
        let data = self
            .data
            .range::<str, _>(range)
            .map(|(key, stored)| Ok((Cow::Borrowed(key.as_str()), Cow::Borrowed(stored))));
        let changes = self
            .changes
            .iter()
            .flat_map(|changes| changes.range::<str, _>(range))
            .map(|(key, stored)| (key.as_str(), stored.as_ref()));
        let page: Result<Page, Infallible> = listing::page(listing::merged(data, changes), listing);
        match page {
            Ok(page) => page,
            Err(never) => match never {},
        }
    }

    /// The key that expired first, if one has by `now_ms`.
    pub(crate) fn first_expired(&self, now_ms: u64) -> Option<String> {
        let (at, key) = self.expiring.first()?;
        (*at <= now_ms).then(|| key.clone())
    }

    pub(crate) fn expiring_count(&self) -> usize {
        self.expiring.len()
    }

    pub(crate) fn len(&self) -> usize {
        let mut len = self.data.len();
        for (key, value) in self.changes.iter().flatten() {
            match (self.data.contains_key(key), value.is_some()) {
                (false, true) => len += 1,
                (true, false) => len -= 1,
                _ => {}
            }
        }
        len
    }
}
