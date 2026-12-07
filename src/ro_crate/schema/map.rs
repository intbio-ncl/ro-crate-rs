use serde::{Deserialize, Serialize};
use std::borrow::Borrow;
use std::hash::Hash;
use std::ops::{Deref, DerefMut, Index};

#[cfg(not(feature = "preserve-order"))]
type MapImpl<K, V> = std::collections::HashMap<K, V>;

#[cfg(feature = "preserve-order")]
type MapImpl<K, V> = indexmap::IndexMap<K, V>;

/// An arbitrary key/value store type
///
/// This is used in various dynamic fields (e.g., those implementing [`DynamicEntityManipulation`]).
/// By default, this wraps a [`HashMap`], meaning the keys can be serialized in an arbitrary order.
/// Enable the `preserve-order` feature to wrap an [`IndexMap`] instead.
///
/// [`DynamicEntityManipulation`]: crate::ro_crate::modify::DynamicEntityManipulation
/// [`HashMap`]: std::collections::HashMap
/// [`IndexMap`]: indexmap::IndexMap
#[derive(Debug, Clone)]
pub struct Map<K, V>(MapImpl<K, V>);

impl<K, V> Map<K, V> {
    /// Creates an empty `Map`.
    pub fn new() -> Self {
        Self(MapImpl::new())
    }

    /// Creates an empty `Map` with at least the specified capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self(MapImpl::with_capacity(capacity))
    }

    /// Removes a key from the map, returning the value at the key if the key was previously in the map.
    ///
    /// When the `preserve-order` feature is enabled, this preserves the order of remaining entries
    /// (via [`shift_remove()`]).
    ///
    /// [`shift_remove()`]: indexmap::IndexMap::shift_remove
    pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Eq + Hash + Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        #[cfg(not(feature = "preserve-order"))]
        {
            self.0.remove(key)
        }
        #[cfg(feature = "preserve-order")]
        {
            self.0.shift_remove(key)
        }
    }

    /// Removes a key from the map, returning the stored key and value if the key was previously in the map.
    ///
    /// When the `preserve-order` feature is enabled, this preserves the order of remaining entries
    /// (via [`shift_remove_entry()`]).
    ///
    /// [`shift_remove_entry()`]: indexmap::IndexMap::shift_remove_entry
    pub fn remove_entry<Q>(&mut self, key: &Q) -> Option<(K, V)>
    where
        K: Eq + Hash + Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        #[cfg(not(feature = "preserve-order"))]
        {
            self.0.remove_entry(key)
        }
        #[cfg(feature = "preserve-order")]
        {
            self.0.shift_remove_entry(key)
        }
    }
}

impl<K, V> Default for Map<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> Deref for Map<K, V> {
    type Target = MapImpl<K, V>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<K, V> DerefMut for Map<K, V> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<K, V> PartialEq for Map<K, V>
where
    K: Eq + Hash,
    V: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl<K, V> Eq for Map<K, V>
where
    K: Eq + Hash,
    V: Eq,
{
}

impl<K, V> Serialize for Map<K, V>
where
    K: Serialize,
    V: Serialize,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.0.serialize(serializer)
    }
}
impl<'de, K, V> Deserialize<'de> for Map<K, V>
where
    K: Deserialize<'de> + Eq + Hash,
    V: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        MapImpl::deserialize(deserializer).map(Self)
    }
}

impl<K, V, const N: usize> From<[(K, V); N]> for Map<K, V>
where
    K: Eq + Hash,
{
    fn from(arr: [(K, V); N]) -> Self {
        Self(MapImpl::from(arr))
    }
}

impl<K, V> FromIterator<(K, V)> for Map<K, V>
where
    K: Eq + Hash,
{
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        Self(MapImpl::from_iter(iter))
    }
}

impl<K, V> Extend<(K, V)> for Map<K, V>
where
    K: Eq + Hash,
{
    fn extend<T: IntoIterator<Item = (K, V)>>(&mut self, iter: T) {
        self.0.extend(iter);
    }
}

impl<K, V> IntoIterator for Map<K, V> {
    type Item = (K, V);
    type IntoIter = <MapImpl<K, V> as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a, K, V> IntoIterator for &'a Map<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = <&'a MapImpl<K, V> as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        (&self.0).into_iter()
    }
}

impl<'a, K, V> IntoIterator for &'a mut Map<K, V> {
    type Item = (&'a K, &'a mut V);
    type IntoIter = <&'a mut MapImpl<K, V> as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        (&mut self.0).into_iter()
    }
}

impl<K, Q, V> Index<&Q> for Map<K, V>
where
    K: Eq + Hash + Borrow<Q>,
    Q: Hash + Eq + ?Sized,
{
    type Output = V;

    fn index(&self, key: &Q) -> &Self::Output {
        &self.0[key]
    }
}

#[cfg(all(test, feature = "preserve-order"))]
mod tests {
    use super::Map;

    #[test]
    fn insertion_preserves_order() {
        let mut map = Map::new();
        for i in 0..1000 {
            map.insert(i, i);
        }

        for (index, k) in map.keys().enumerate() {
            assert_eq!(index, *k);
        }
    }

    #[test]
    fn remove_preserves_order() {
        let mut map = Map::from([("a", 1), ("b", 2), ("c", 3), ("d", 4)]);
        assert_eq!(map.remove("b"), Some(2));
        let keys: Vec<_> = map.keys().copied().collect();
        assert_eq!(keys, vec!["a", "c", "d"]);
    }

    #[test]
    fn remove_entry_preserves_order() {
        let mut map = Map::from([("a", 1), ("b", 2), ("c", 3), ("d", 4)]);
        assert_eq!(map.remove_entry("b"), Some(("b", 2)));
        let keys: Vec<_> = map.keys().copied().collect();
        assert_eq!(keys, vec!["a", "c", "d"]);
    }
}
