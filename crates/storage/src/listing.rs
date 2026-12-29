//! Reading the keys that start with a prefix, in order, a page at a time.

use std::collections::BTreeMap;
use std::ops::Bound;

/// Which keys to list. A page is read in one step, between two writes, so it is one moment of
/// the data; the next page may show a later one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listing {
    /// Only keys that start with this. Empty: every key.
    pub prefix: String,
    /// Only keys after this one, in byte order: the last key of the page before.
    pub after: Option<String>,
    /// The most keys in the page.
    pub limit: usize,
    /// About how many bytes of keys and values the page may hold. One key always fits, however
    /// large, or a listing could never get past it.
    pub max_bytes: usize,
    /// Whether to include the values.
    pub values: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedKey {
    pub key: String,
    /// `None` if the listing did not ask for values.
    pub value: Option<Vec<u8>>,
    /// When the key expires, in milliseconds since the Unix epoch, if it does.
    pub expires_at_ms: Option<u64>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Page {
    /// In byte order of the keys.
    pub entries: Vec<ListedKey>,
    /// More keys follow: ask again with `after` set to the last one here.
    pub more: bool,
}

/// A value and when it expires.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Stored {
    pub value: Vec<u8>,
    /// Milliseconds since the Unix epoch, 0 if it does not expire.
    pub expires_at_ms: u64,
}

/// Reads one page from `data` with `changes` (written: `Some`, deleted: `None`) on top of it.
pub(crate) fn list(
    data: &BTreeMap<String, Stored>,
    changes: Option<&BTreeMap<String, Option<Stored>>>,
    listing: &Listing,
) -> Page {
    let from = match listing.after.as_deref() {
        Some(after) if after >= listing.prefix.as_str() => Bound::Excluded(after),
        _ => Bound::Included(listing.prefix.as_str()),
    };
    let range = (from, Bound::Unbounded);
    let mut data = data.range::<str, _>(range).peekable();
    let mut changes = changes
        .into_iter()
        .flat_map(|changes| changes.range::<str, _>(range))
        .peekable();

    let mut page = Page::default();
    let mut bytes = 0;
    loop {
        // The lower key of the two comes next; of the same key, what changed counts.
        let changed = match (data.peek(), changes.peek()) {
            (None, None) => break,
            (Some((old, _)), Some((new, _))) => new <= old,
            (_, new) => new.is_some(),
        };
        let next = if changed {
            let next = changes.next().map(|(key, stored)| (key, stored.as_ref()));
            data.next_if(|(old, _)| next.is_some_and(|(new, _)| new == *old));
            next
        } else {
            data.next().map(|(key, stored)| (key, Some(stored)))
        };
        let Some((key, stored)) = next.filter(|(key, _)| key.starts_with(&listing.prefix)) else {
            break;
        };
        let Some(stored) = stored else {
            continue; // deleted meanwhile
        };
        let value = listing.values.then_some(&stored.value);
        bytes += key.len() + value.map_or(0, Vec::len);
        let full = !page.entries.is_empty() && bytes > listing.max_bytes;
        if full || page.entries.len() >= listing.limit {
            page.more = true;
            break;
        }
        page.entries.push(ListedKey {
            key: key.clone(),
            value: value.cloned(),
            expires_at_ms: (stored.expires_at_ms > 0).then_some(stored.expires_at_ms),
        });
    }
    page
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, KvStore};

    fn put(store: &mut KvStore, key: &str, value: &str) {
        store.apply(&Command::Put {
            key: key.into(),
            value: value.as_bytes().to_vec(),
        });
    }

    fn all(prefix: &str) -> Listing {
        Listing {
            prefix: prefix.into(),
            after: None,
            limit: 1000,
            max_bytes: 1 << 20,
            values: true,
        }
    }

    fn keys(page: &Page) -> Vec<&str> {
        page.entries.iter().map(|e| e.key.as_str()).collect()
    }

    fn sample() -> KvStore {
        let mut store = KvStore::new();
        for key in ["b/2", "a", "b/10", "b", "c", "b/1", "b0", "é"] {
            put(&mut store, key, key);
        }
        store
    }

    #[test]
    fn only_keys_with_the_prefix_are_listed_in_byte_order() {
        let store = sample();
        let page = store.list(&all("b/"));
        assert_eq!(keys(&page), ["b/1", "b/10", "b/2"]);
        assert!(!page.more);
        assert_eq!(page.entries[1].value, Some(b"b/10".to_vec()));
        assert_eq!(
            keys(&store.list(&all("b"))),
            ["b", "b/1", "b/10", "b/2", "b0"]
        );
        assert_eq!(store.list(&all("")).entries.len(), 8);
        assert_eq!(store.list(&all("x")), Page::default());
    }

    #[test]
    fn pages_follow_each_other_without_a_gap_or_a_repeat() {
        let store = sample();
        for limit in 1..=9 {
            let (mut found, mut after) = (Vec::new(), None);
            loop {
                let page = store.list(&Listing {
                    after,
                    limit,
                    ..all("")
                });
                assert!(page.entries.len() <= limit);
                found.extend(page.entries.iter().map(|e| e.key.clone()));
                if !page.more {
                    break;
                }
                after = found.last().cloned();
            }
            assert_eq!(found, ["a", "b", "b/1", "b/10", "b/2", "b0", "c", "é"]);
        }
    }

    #[test]
    fn after_may_be_a_key_that_is_gone_or_lies_outside_the_prefix() {
        let store = sample();
        let after = |after: &str| {
            let page = store.list(&Listing {
                after: Some(after.into()),
                ..all("b/")
            });
            page.entries.into_iter().map(|e| e.key).collect::<Vec<_>>()
        };
        assert_eq!(after("b/1x"), ["b/2"]);
        assert_eq!(after("a"), ["b/1", "b/10", "b/2"]);
        assert!(after("c").is_empty());
    }

    #[test]
    fn a_page_ends_when_it_holds_enough_bytes_but_never_empty() {
        let mut store = KvStore::new();
        for key in ["k1", "k2", "k3"] {
            put(&mut store, key, "12345678"); // 10 bytes each with the key
        }
        let with = |max_bytes, values| {
            store.list(&Listing {
                max_bytes,
                values,
                ..all("k")
            })
        };
        assert_eq!(keys(&with(20, true)), ["k1", "k2"]);
        assert!(with(20, true).more);
        assert_eq!(keys(&with(1, true)), ["k1"]);
        assert!(!with(30, true).more);
        // Without the values only the keys count, and no value is there.
        let page = with(6, false);
        assert_eq!(keys(&page), ["k1", "k2", "k3"]);
        assert!(page.entries.iter().all(|e| e.value.is_none()));
    }

    /// The same writes to a store that is frozen half way must list the same.
    #[test]
    fn a_frozen_store_lists_what_changed_meanwhile() {
        let mut store = sample();
        let frozen = store.freeze();
        put(&mut store, "b/1", "new");
        put(&mut store, "b/15", "added");
        put(&mut store, "b/3", "last");
        for key in ["b/2", "b/10", "nothing"] {
            store.apply(&Command::Delete { key: key.into() });
        }
        let while_frozen = store.list(&all("b/"));
        assert_eq!(keys(&while_frozen), ["b/1", "b/15", "b/3"]);
        assert_eq!(while_frozen.entries[0].value, Some(b"new".to_vec()));
        drop(frozen);
        store.thaw();
        assert_eq!(store.list(&all("b/")), while_frozen);
    }
}
