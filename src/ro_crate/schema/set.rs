use serde::{Deserialize, Serialize};
use std::borrow::Borrow;
use std::hash::Hash;
use std::ops::{Deref, DerefMut};

#[cfg(not(feature = "preserve-order"))]
type SetImpl<T> = std::collections::HashSet<T>;

#[cfg(feature = "preserve-order")]
type SetImpl<T> = indexmap::IndexSet<T>;

/// An arbitrary key store type
///
/// By default, this wraps a [`HashSet`], meaning the values can be serialized in an arbitrary order.
/// Enable the `preserve-order` feature to wrap an [`IndexSet`] instead.
///
/// [`HashSet`]: std::collections::HashSet
/// [`IndexSet`]: indexmap::IndexSet
#[derive(Debug, Clone)]
pub struct Set<T>(SetImpl<T>);

impl<T> Set<T> {
    /// Creates an empty `Set`.
    pub fn new() -> Self {
        Self(SetImpl::new())
    }

    /// Creates an empty `Set` with at least the specified capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self(SetImpl::with_capacity(capacity))
    }

    /// Removes a value from the set. Returns whether the value was present in the set.
    ///
    /// When the `preserve-order` feature is enabled, this preserves the order of remaining entries
    /// (via [`shift_remove()`]).
    ///
    /// [`shift_remove()`]: indexmap::IndexSet::shift_remove
    pub fn remove<Q>(&mut self, value: &Q) -> bool
    where
        T: Eq + Hash + Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        #[cfg(not(feature = "preserve-order"))]
        {
            self.0.remove(value)
        }
        #[cfg(feature = "preserve-order")]
        {
            self.0.shift_remove(value)
        }
    }

    /// Removes and returns the value in the set, if any, that is equal to the given one.
    ///
    /// When the `preserve-order` feature is enabled, this preserves the order of remaining entries
    /// (via [`shift_take()`]).
    ///
    /// [`shift_take()`]: indexmap::IndexSet::shift_take
    pub fn take<Q>(&mut self, value: &Q) -> Option<T>
    where
        T: Eq + Hash + Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        #[cfg(not(feature = "preserve-order"))]
        {
            self.0.take(value)
        }
        #[cfg(feature = "preserve-order")]
        {
            self.0.shift_take(value)
        }
    }
}

impl<T> Default for Set<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Deref for Set<T> {
    type Target = SetImpl<T>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> DerefMut for Set<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<T> PartialEq for Set<T>
where
    T: Eq + Hash,
{
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl<T> Eq for Set<T> where T: Eq + Hash {}

impl<T> Serialize for Set<T>
where
    T: Serialize,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.0.serialize(serializer)
    }
}

impl<'de, T> Deserialize<'de> for Set<T>
where
    T: Deserialize<'de> + Eq + Hash,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        SetImpl::deserialize(deserializer).map(Self)
    }
}

impl<T, const N: usize> From<[T; N]> for Set<T>
where
    T: Eq + Hash,
{
    fn from(arr: [T; N]) -> Self {
        Self(SetImpl::from(arr))
    }
}

impl<T> FromIterator<T> for Set<T>
where
    T: Eq + Hash,
{
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Self(SetImpl::from_iter(iter))
    }
}

impl<T> Extend<T> for Set<T>
where
    T: Eq + Hash,
{
    fn extend<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        self.0.extend(iter);
    }
}

impl<T> IntoIterator for Set<T> {
    type Item = T;
    type IntoIter = <SetImpl<T> as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a, T> IntoIterator for &'a Set<T> {
    type Item = &'a T;
    type IntoIter = <&'a SetImpl<T> as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        (&self.0).into_iter()
    }
}

#[cfg(all(test, feature = "preserve-order"))]
mod tests {
    use super::Set;

    #[test]
    fn insertion_preserves_order() {
        let mut set = Set::new();
        for i in 0..1000 {
            set.insert(i);
        }

        for (index, v) in set.iter().enumerate() {
            assert_eq!(index, *v);
        }
    }

    #[test]
    fn remove_preserves_order() {
        let mut set = Set::from(["a", "b", "c", "d"]);
        assert!(set.remove("b"));
        let values: Vec<_> = set.iter().copied().collect();
        assert_eq!(values, vec!["a", "c", "d"]);
    }

    #[test]
    fn take_preserves_order() {
        let mut set = Set::from(["a", "b", "c", "d"]);
        assert_eq!(set.take("b"), Some("b"));
        let values: Vec<_> = set.iter().copied().collect();
        assert_eq!(values, vec!["a", "c", "d"]);
    }
}
