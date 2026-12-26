//! The decoded prices of one catalog model.

use std::{collections::BTreeMap, ops::Index};

use striatum_core::BillingRate;

use crate::account_state::SharedText;

/// A level follows the context band but precedes the optional cache lifetime.
fn split_lifetime(key: &str) -> (&str, &str) {
    key.split_at(key.find(".ttl.").unwrap_or(key.len()))
}

pub(super) fn without_mode<'a>(key: &'a str, mode: &str) -> Option<(&'a str, &'a str)> {
    let (base, lifetime) = split_lifetime(key);
    Some((base.strip_suffix(mode)?, lifetime))
}

pub(super) fn with_mode(key: &str, mode: &str) -> String {
    let (base, lifetime) = split_lifetime(key);
    format!("{base}{mode}{lifetime}")
}

/// Rates by fact key, in key order. The catalog holds one of these for each of
/// its thousands of models, most with fewer than ten rates: an exactly sized
/// list takes a fraction of a `BTreeMap`, whose smallest node has room for
/// eleven, and the few distinct fact keys are stored once for all models.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct RateMap(Vec<(SharedText, BillingRate)>);

impl RateMap {
    fn position(&self, key: &str) -> Result<usize, usize> {
        self.0
            .binary_search_by(|(known, _)| known.as_str().cmp(key))
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&str, &BillingRate)> {
        self.0.iter().map(|(key, rate)| (key.as_str(), rate))
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &str> {
        self.iter().map(|(key, _)| key)
    }

    /// An owned map, for a caller that adds or replaces rates.
    pub(super) fn to_map(&self) -> BTreeMap<String, BillingRate> {
        self.iter()
            .map(|(key, rate)| (key.to_owned(), rate.clone()))
            .collect()
    }
}

impl FromIterator<(String, BillingRate)> for RateMap {
    fn from_iter<I: IntoIterator<Item = (String, BillingRate)>>(rates: I) -> Self {
        // Sort first, and let the last of several equal keys win, like any map.
        let sorted: BTreeMap<_, _> = rates.into_iter().collect();
        let mut rates = Vec::with_capacity(sorted.len());
        rates.extend(
            sorted
                .into_iter()
                .map(|(key, rate)| (SharedText::from(key), rate)),
        );
        Self(rates)
    }
}

impl<Q: AsRef<str> + ?Sized> Index<&Q> for RateMap {
    type Output = BillingRate;
    fn index(&self, key: &Q) -> &BillingRate {
        let at = self
            .position(key.as_ref())
            .expect("the model has a rate for this key");
        &self.0[at].1
    }
}

#[cfg(test)]
impl RateMap {
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn contains_key(&self, key: &str) -> bool {
        self.position(key).is_ok()
    }

    pub(super) fn insert(&mut self, key: SharedText, rate: BillingRate) {
        match self.position(&key) {
            Ok(at) => self.0[at].1 = rate,
            Err(at) => self.0.insert(at, (key, rate)),
        }
    }

    pub(super) fn remove(&mut self, key: &str) -> Option<BillingRate> {
        let at = self.position(key).ok()?;
        Some(self.0.remove(at).1)
    }

    pub(super) fn retain(&mut self, mut keep: impl FnMut(&str, &mut BillingRate) -> bool) {
        self.0.retain_mut(|(key, rate)| keep(key, rate));
    }
}

#[cfg(test)]
impl PartialEq<BTreeMap<String, BillingRate>> for RateMap {
    fn eq(&self, other: &BTreeMap<String, BillingRate>) -> bool {
        self.to_map() == *other
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rate_map_reads_like_the_map_it_replaces_and_holds_no_spare_room() {
        let map = BTreeMap::from([
            ("rate.output".to_owned(), BillingRate::Priced { rate: 2.0 }),
            ("rate.cache_read".to_owned(), BillingRate::Unpriced),
            ("rate.input".to_owned(), BillingRate::NotBilled),
        ]);
        let rates: RateMap = map.clone().into_iter().rev().collect();
        assert_eq!(rates.to_map(), map);
        assert!(rates.keys().eq(map.keys().map(String::as_str)));
        for (key, rate) in &map {
            assert_eq!(&rates[key], rate);
        }
        assert_eq!(rates.0.capacity(), map.len());
        let again: RateMap = map.into_iter().collect();
        assert!(
            std::ptr::eq(rates.0[0].0.as_str(), again.0[0].0.as_str()),
            "models share each fact key"
        );
    }
}
