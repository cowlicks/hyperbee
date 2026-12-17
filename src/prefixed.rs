//! Implementation of [`Prefixed`] a "sub" [`Hyperbee`](crate::Hyperbee) used for grouping data.

use std::{
    ops::{Bound, RangeBounds},
    sync::Arc,
};

use derive_builder::Builder;
use futures_lite::{Stream, StreamExt};

use crate::{
    diff::{diff, Difference, KeyRange},
    error::HyperbeeError,
    keys::InfiniteKeys,
    traverse::{
        KeyDataResult,
        LimitValue::{Finite, Infinite},
        TraverseConfig,
    },
    watch::{watch, VersionChange},
    KeyValueData, Tree,
};

pub static DEFAULT_PREFIXED_SEPERATOR: &[u8; 1] = b"\0";
#[cfg_attr(feature = "ffi", derive(uniffi::Record))]
#[derive(Builder, Debug, Clone)]
#[builder(derive(Debug))]
pub struct PrefixedConfig {
    #[builder(default = "DEFAULT_PREFIXED_SEPERATOR.to_vec()")]
    /// The seperator between the prefix and the key. The default is the NULL byte `b"\0"` which is
    /// the same as the [JavaScript
    /// implementation](https://docs.pears.com/building-blocks/hyperbee#const-sub-db.sub-sub-prefix-options).
    pub seperator: Vec<u8>,
}

impl Default for PrefixedConfig {
    fn default() -> Self {
        Self {
            seperator: DEFAULT_PREFIXED_SEPERATOR.to_vec(),
        }
    }
}

/// A "sub" [`Hyperbee`](crate::Hyperbee), used for grouping data.
///
/// [`get`](Self::get), [`put`](Self::put), [`del`](Self::del), [`traverse`](Self::traverse)
/// operations are automatically prefixed with [`Prefixed::prefix`] + [`PrefixedConfig::seperator`]
/// where appropriate.
#[derive(Debug)]
pub struct Prefixed {
    /// All keys inserted with [`Prefixed::put`] are prefixed with this value
    pub prefix: Vec<u8>,
    tree: Arc<Tree>,
    conf: PrefixedConfig,
}

// We use this to DRY the code for getting a prefixed key.
// The prefixed key is a slice, so we can't build it within a func and return it
// (because we cant return a reference to a value made within a function)
macro_rules! with_key_prefix {
    ($self:ident, $key:expr) => {
        &[&$self.prefix, &$self.conf.seperator, $key].concat()
    };
}
impl Prefixed {
    pub(crate) fn new(prefix: &[u8], tree: Arc<Tree>, conf: PrefixedConfig) -> Self {
        Self {
            prefix: prefix.to_vec(),
            tree,
            conf,
        }
    }

    /// Get the value corresponding to the provided `key` from the Hyperbee
    /// # Errors
    /// When `Hyperbee.get_root` fails
    pub async fn get(&self, key: &[u8]) -> Result<Option<(u64, Option<Vec<u8>>)>, HyperbeeError> {
        let prefixed_key: &[u8] = with_key_prefix!(self, key);
        self.tree.get(prefixed_key).await
    }

    /// Insert the given key and value into the tree
    /// Returs the `seq` of the new key, and `Option<u64>` which contains the `seq` of the old key
    /// if it was replaced.
    #[tracing::instrument(level = "trace", skip(self), ret)]
    pub async fn put(
        &self,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<(Option<u64>, u64), HyperbeeError> {
        let prefixed_key: &[u8] = with_key_prefix!(self, key);
        self.tree.put(prefixed_key, value).await
    }

    /// Like [`Prefixed::put`] but takes a `compare_and_swap` function.
    /// The `compared_and_swap` function is called with the old key (if present), and the new key.
    /// The new key is only inserted if `compare_and_swap` returns true.
    /// Returs two `Option<u64>`s. The first is the old key, the second is the new key.
    pub async fn put_compare_and_swap(
        &self,
        key: &[u8],
        value: Option<&[u8]>,
        cas: impl FnOnce(Option<&KeyValueData>, &KeyValueData) -> bool,
    ) -> Result<(Option<u64>, Option<u64>), HyperbeeError> {
        let prefixed_key: &[u8] = with_key_prefix!(self, key);
        self.tree
            .put_compare_and_swap(prefixed_key, value, cas)
            .await
    }

    /// Delete the given key from the tree
    /// Returns the `seq` from the key if it was deleted.
    pub async fn del(&self, key: &[u8]) -> Result<Option<u64>, HyperbeeError> {
        let prefixed_key: &[u8] = with_key_prefix!(self, key);
        self.tree.del(prefixed_key).await
    }

    /// Like [`Prefixed::del`] but takes a `compare_and_swap` function.
    /// Before deleting the function is called with existing key's [`KeyValueData`].
    /// The key is only deleted if `compare_and_swap` returs true.
    /// Returns the `bool` representing the result of `compare_and_swap`, and the `seq` for the
    /// key.
    pub async fn del_compare_and_swap(
        &self,
        key: &[u8],
        cas: impl FnOnce(&KeyValueData) -> bool,
    ) -> Result<Option<(bool, u64)>, HyperbeeError> {
        let prefixed_key: &[u8] = with_key_prefix!(self, key);
        self.tree.del_compare_and_swap(prefixed_key, cas).await
    }

    /// Travese prefixed keys. If you provide [`TraverseConfig::min_value`] or
    /// [`TraverseConfig::max_value`] it should not include the prefix.
    /// Note that the key that is yielded has [`Self::prefix`] + [`PrefixedConfig::seperator`]
    /// stripped (which is the same behavior as JavaScript [Hyperbee's](https://docs.pears.com/building-blocks/hyperbee) method [`.sub`](https://docs.pears.com/building-blocks/hyperbee#const-sub-db.sub-sub-prefix-options)
    pub async fn traverse<'a>(
        &self,
        conf: &TraverseConfig,
    ) -> Result<impl Stream<Item = KeyDataResult> + Send + 'a, HyperbeeError> {
        let (min_value, min_inclusive) = match &conf.min_value {
            Infinite(_) => (Finite(self.start_of_keys()), true),
            Finite(key) => (
                Finite(with_key_prefix!(self, key.as_slice()).to_vec()),
                conf.min_inclusive,
            ),
        };

        let (max_value, max_inclusive) = match &conf.max_value {
            Infinite(_) => (
                first_key_without_prefix(&self.start_of_keys())
                    .map_or(Infinite(InfiniteKeys::Positive), Finite),
                false,
            ),
            Finite(key) => (
                Finite(with_key_prefix!(self, key.as_slice()).to_vec()),
                conf.max_inclusive,
            ),
        };

        let bounded_conf = TraverseConfig {
            min_value,
            min_inclusive,
            max_value,
            max_inclusive,
            reversed: conf.reversed,
        };

        let stream = self.tree.traverse(bounded_conf).await?;
        let prefix_length = self.start_of_keys().len();
        Ok(stream.map(move |key_value| strip_prefix(key_value?, prefix_length)))
    }

    /// Like [`Hyperbee::diff`](crate::Hyperbee::diff), for the keys of this sub. Neither `range`
    /// nor the keys in the stream include the prefix.
    pub fn diff(
        &self,
        version_before: u64,
        range: impl RangeBounds<Vec<u8>>,
    ) -> impl Stream<Item = Result<Difference, HyperbeeError>> + Send + 'static {
        let blocks = self.tree.blocks.clone();
        let prefix_length = self.start_of_keys().len();
        diff(
            blocks,
            version_before,
            self.tree.version(),
            self.with_prefix(range),
        )
        .map(move |difference| {
            let Difference { before, after } = difference?;
            let strip_prefix = |key_value| strip_prefix(key_value, prefix_length);
            Ok(Difference {
                before: before.map(strip_prefix).transpose()?,
                after: after.map(strip_prefix).transpose()?,
            })
        })
    }

    /// Like [`Hyperbee::watch`](crate::Hyperbee::watch), for the keys of this sub. `range` does not
    /// include the prefix.
    /// # Errors
    /// when this is a sub of a [checkout](crate::Hyperbee::checkout), which never changes
    pub fn watch(
        &self,
        range: impl RangeBounds<Vec<u8>>,
    ) -> Result<
        impl Stream<Item = Result<VersionChange, HyperbeeError>> + Send + 'static,
        HyperbeeError,
    > {
        watch(self.tree.blocks.clone(), self.with_prefix(range))
    }

    /// `range` of this sub's keys, as they are in the whole tree.
    fn with_prefix(&self, range: impl RangeBounds<Vec<u8>>) -> KeyRange {
        let add_prefix = |key: &Vec<u8>| with_key_prefix!(self, key.as_slice()).to_vec();
        let start = match range.start_bound() {
            Bound::Unbounded => Bound::Included(self.start_of_keys()),
            bound => bound.map(add_prefix),
        };
        let end = match range.end_bound() {
            Bound::Unbounded => first_key_without_prefix(&self.start_of_keys())
                .map_or(Bound::Unbounded, Bound::Excluded),
            bound => bound.map(add_prefix),
        };
        (start, end)
    }

    /// What every key in this sub starts with.
    fn start_of_keys(&self) -> Vec<u8> {
        [&self.prefix[..], &self.conf.seperator].concat()
    }
}

fn strip_prefix(mut key_value: KeyValueData, prefix_length: usize) -> KeyDataResult {
    key_value.key.drain(..prefix_length);
    Ok(key_value)
}

/// The first key after all those that start with `prefix`. `None` if there can be none after them.
fn first_key_without_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let last_to_increment = prefix.iter().rposition(|byte| *byte != u8::MAX)?;
    let mut key = prefix[..=last_to_increment].to_vec();
    key[last_to_increment] += 1;
    Some(key)
}

#[cfg(test)]
mod test {
    use futures_lite::{future::poll_once, StreamExt};

    use super::{
        first_key_without_prefix, Finite, PrefixedConfig, PrefixedConfigBuilder,
        DEFAULT_PREFIXED_SEPERATOR,
    };
    use crate::{
        traverse::{KeyDataResult, TraverseConfig, TraverseConfigBuilder},
        Hyperbee,
    };

    #[test]
    fn prefixed_conf() -> Result<(), Box<dyn std::error::Error>> {
        let p = PrefixedConfigBuilder::default().build()?;
        assert_eq!(p.seperator, b"\0");
        let p = PrefixedConfig::default();
        assert_eq!(p.seperator, b"\0");
        Ok(())
    }

    #[test]
    fn first_key_without_a_prefix() {
        assert_eq!(first_key_without_prefix(b"foo"), Some(b"fop".to_vec()));
        assert_eq!(first_key_without_prefix(&[1, 2, u8::MAX]), Some(vec![1, 3]));
        assert_eq!(first_key_without_prefix(&[u8::MAX]), None);
        assert_eq!(first_key_without_prefix(&[]), None);
    }

    #[tokio::test]
    async fn prefix() -> Result<(), Box<dyn std::error::Error>> {
        let hb = Hyperbee::from_ram().await?;

        let prefix = b"my_prefix";
        let key = b"hello";

        let prefixed_hb = hb.sub(prefix, Default::default());

        hb.put(key, Some(b"no prefix")).await?;

        prefixed_hb.put(key, Some(b"with prefix")).await?;

        // regular no prefix
        let Some((_, Some(res))) = hb.get(key).await? else {
            panic!("could not get key")
        };
        assert_eq!(res, b"no prefix");
        // with prefix
        let Some((_, Some(res))) = prefixed_hb.get(key).await? else {
            panic!("could not get key")
        };
        assert_eq!(res, b"with prefix");
        // regular no prefix
        // with prefix
        let manually_prefixed_key = [
            prefix.to_vec(),
            DEFAULT_PREFIXED_SEPERATOR.to_vec(),
            key.to_vec(),
        ]
        .concat();

        // with prefix from regular
        let Some((_, Some(res))) = hb.get(&manually_prefixed_key).await? else {
            panic!("could not get key")
        };
        assert_eq!(res, b"with prefix");

        // reg delete does not delete prefixed
        assert!(hb.del(key).await?.is_some());
        // reg is gone
        assert!(hb.get(key).await?.is_none());
        // prefixed still there, accessible by reg hb
        assert!(hb.get(&manually_prefixed_key).await?.is_some());
        // prefixed hb still gets key
        assert!(prefixed_hb.get(key).await?.is_some());
        // prefixed hb delete works
        assert!(prefixed_hb.del(key).await?.is_some());
        // it's gone now
        assert!(prefixed_hb.get(key).await?.is_none());
        Ok(())
    }

    use futures_lite::Stream;
    #[tokio::test]
    async fn prefixed_traverse_basic() -> Result<(), Box<dyn std::error::Error>> {
        let hb = Hyperbee::from_ram().await?;

        let prefix = b"p:";

        let prefixed_hb = hb.sub(prefix, Default::default());

        hb.put(b"a", None).await?;
        hb.put(b"b", None).await?;

        prefixed_hb.put(b"c", None).await?;
        prefixed_hb.put(b"a", None).await?;
        prefixed_hb.put(b"b", None).await?;
        prefixed_hb.put(b"e", None).await?;
        prefixed_hb.put(b"f", None).await?;

        hb.put(b"d", None).await?;
        hb.put(b"e", None).await?;
        // prefix + 1
        hb.put(&first_key_without_prefix(prefix).unwrap(), None)
            .await?;

        let mut expected: Vec<Vec<u8>> = vec![b"a", b"b", b"c", b"e", b"f"]
            .into_iter()
            .map(|x| x.to_vec())
            .collect();

        async fn collect(x: impl Stream<Item = KeyDataResult>) -> Vec<Vec<u8>> {
            x.collect::<Vec<KeyDataResult>>()
                .await
                .into_iter()
                .map(|x| x.unwrap().key)
                .collect()
        }

        let stream = prefixed_hb.traverse(&TraverseConfig::default()).await?;
        let res = collect(stream).await;
        assert_eq!(res, expected);

        // with lower bound
        let conf = TraverseConfigBuilder::default()
            .min_value(Finite(b"b".into()))
            .build()?;
        let stream = prefixed_hb.traverse(&conf).await?;
        let res = collect(stream).await;
        assert_eq!(res, expected[1..]);

        // with lower bound exclusive
        let conf = TraverseConfigBuilder::default()
            .min_value(Finite(b"a".into()))
            .min_inclusive(false)
            .build()?;
        let stream = prefixed_hb.traverse(&conf).await?;
        let res = collect(stream).await;
        assert_eq!(res, expected[1..]);

        // with upper bound
        let conf = TraverseConfigBuilder::default()
            .max_value(Finite(b"e".into()))
            .build()?;
        let stream = prefixed_hb.traverse(&conf).await?;
        let res = collect(stream).await;
        assert_eq!(res, expected[..4]);

        // exclusive upper bound
        let conf = TraverseConfigBuilder::default()
            .max_value(Finite(b"f".into()))
            .max_inclusive(false)
            .build()?;
        let stream = prefixed_hb.traverse(&conf).await?;
        let res = collect(stream).await;
        assert_eq!(res, expected[..4]);

        expected.reverse();
        // reversed
        let conf = TraverseConfigBuilder::default().reversed(true).build()?;
        let stream = prefixed_hb.traverse(&conf).await?;
        let res = collect(stream).await;
        assert_eq!(res, expected);

        // with lower bound
        let conf = TraverseConfigBuilder::default()
            .reversed(true)
            .min_value(Finite(b"b".into()))
            .build()?;
        let stream = prefixed_hb.traverse(&conf).await?;
        let res = collect(stream).await;
        assert_eq!(res, expected[..4]);

        // with lower bound exclusive
        let conf = TraverseConfigBuilder::default()
            .reversed(true)
            .min_value(Finite(b"a".into()))
            .min_inclusive(false)
            .build()?;
        let stream = prefixed_hb.traverse(&conf).await?;
        let res = collect(stream).await;
        assert_eq!(res, expected[..4]);

        // with upper bound
        let conf = TraverseConfigBuilder::default()
            .reversed(true)
            .max_value(Finite(b"e".into()))
            .build()?;
        let stream = prefixed_hb.traverse(&conf).await?;
        let res = collect(stream).await;
        assert_eq!(res, expected[1..]);

        // exclusive upper bound
        let conf = TraverseConfigBuilder::default()
            .reversed(true)
            .max_value(Finite(b"f".into()))
            .max_inclusive(false)
            .build()?;
        let stream = prefixed_hb.traverse(&conf).await?;
        let res = collect(stream).await;
        assert_eq!(res, expected[1..]);
        Ok(())
    }

    /// One sub's prefix can start with another's.
    #[tokio::test]
    async fn a_sub_has_only_its_own_keys() -> Result<(), Box<dyn std::error::Error>> {
        let hb = Hyperbee::from_ram().await?;
        let version_before = hb.version();
        hb.put(b"a", None).await?;
        hb.put(b"ab", None).await?;
        hb.sub(b"ab", PrefixedConfig::default())
            .put(b"other", None)
            .await?;
        let sub = hb.sub(b"a", PrefixedConfig::default());
        sub.put(b"key", None).await?;

        let keys: Vec<Vec<u8>> = sub
            .traverse(&TraverseConfig::default())
            .await?
            .map(|key_value| key_value.map(|key_value| key_value.key))
            .try_collect()
            .await?;
        assert_eq!(keys, [b"key"]);

        let added: Vec<Vec<u8>> = sub
            .diff(version_before, ..)
            .map(|difference| difference.map(|difference| difference.after.unwrap().key))
            .try_collect()
            .await?;
        assert_eq!(added, [b"key"]);

        let mut changes = Box::pin(sub.watch(..)?);
        hb.put(b"ab", None).await?;
        assert!(poll_once(changes.next()).await.is_none());
        sub.put(b"key", None).await?;
        assert!(changes.next().await.transpose()?.is_some());
        Ok(())
    }
}
