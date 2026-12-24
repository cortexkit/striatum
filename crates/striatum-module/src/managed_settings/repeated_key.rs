//! Finds a key that stands twice in one object of a settings file.
//!
//! JSON readers keep the last one and say nothing, but the CortexKit service
//! refuses such a file without naming the key.

use std::collections::BTreeSet;
use std::fmt;

use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

/// The path of the first repeated key, in the form that settings are named in.
pub(super) fn find(json: &str) -> Option<String> {
    let mut found = None;
    let place = Place {
        path: String::new(),
        found: &mut found,
    };
    // A document that isn't JSON has been refused with its own words before.
    let _ = place.deserialize(&mut serde_json::Deserializer::from_str(json));
    found
}

struct Place<'a> {
    path: String,
    found: &'a mut Option<String>,
}

impl<'de> DeserializeSeed<'de> for Place<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Place<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a settings value")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut seen = BTreeSet::new();
        while let Some(key) = map.next_key::<String>()? {
            let escaped = key.replace('~', "~0").replace('/', "~1");
            let path = format!("{}/{escaped}", self.path);
            if !seen.insert(key) {
                self.found.get_or_insert(path);
                map.next_value::<IgnoredAny>()?;
                continue;
            }
            map.next_value_seed(Place {
                path,
                found: &mut *self.found,
            })?;
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        for index in 0.. {
            let item = Place {
                path: format!("{}/{index}", self.path),
                found: &mut *self.found,
            };
            if seq.next_element_seed(item)?.is_none() {
                break;
            }
        }
        Ok(())
    }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }
}
