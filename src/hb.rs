use std::{fmt::Debug, ops::RangeBounds, path::Path, sync::Arc};

use derive_builder::Builder;
use futures_lite::Stream;
use hypercore::{AppendOutcome, Hypercore};

use crate::{
    batch::Batch,
    diff::{diff, Difference},
    error::HyperbeeError,
    messages::{header::Metadata, Header},
    prefixed::{Prefixed, PrefixedConfig},
    traverse::{KeyDataResult, TraverseConfig},
    tree::Tree,
    watch::{watch, VersionChange},
    KeyValueData,
};

/// An append only B-Tree built on [`Hypercore`](hypercore::Hypercore).
///
/// It provides a key-value store API, with methods for [inserting](Hyperbee::put),
/// [getting](Hyperbee::get), and [deleting](Hyperbee::del) key-value pair. As well as creating
/// [sorted iterators](Hyperbee::traverse), and ["sub" B-Trees](Hyperbee::sub) for grouping related
/// data.
///
/// Cloning is cheap: clones share the same tree and [`Hypercore`](hypercore::Hypercore). Use a
/// clone to get a future that doesn't borrow the original, e.g. to store it alongside other work:
/// `let hb = hb.clone(); async move { hb.get(&key).await }`.
#[derive(Debug, Clone, Builder)]
#[builder(pattern = "owned", derive(Debug))]
pub struct Hyperbee {
    tree: Arc<Tree>,
}

impl Hyperbee {
    /// Get the underlying [`Hypercore`]. To replicate the bee, replicate its core:
    /// `bee.core().replicate(stream)`, then poll the returned
    /// [`Replicator`](hypercore::replication::Replicator).
    pub fn core(&self) -> &Hypercore {
        self.tree.core()
    }

    /// The number of blocks in the hypercore.
    /// The first block is always the header block so:
    /// `version` would be the `seq` of the next block
    /// `version - 1` is most recent block
    ///
    /// For a [checkout](Hyperbee::checkout), the version it was made with.
    pub fn version(&self) -> u64 {
        self.tree.version()
    }

    /// The header every Hyperbee's core starts with. Waits for a peer to supply it if it is not
    /// stored locally, and on an empty core waits for it to be written. JS `bee.getHeader()`.
    /// # Errors
    /// when the core's first block cannot be decoded as a header
    pub async fn get_header(&self) -> Result<Header, HyperbeeError> {
        self.tree.get_header().await
    }

    /// Create the header for the Hyperbee. This must be done before writing anything else to the
    /// tree.
    pub async fn create_header(
        &self,
        metadata: Option<Metadata>,
    ) -> Result<AppendOutcome, HyperbeeError> {
        self.tree.create_header(metadata).await
    }

    #[cfg(feature = "debug")]
    /// The number of levels in the tree
    pub async fn height(&self) -> Result<usize, HyperbeeError> {
        self.tree.height().await
    }

    #[cfg(feature = "debug")]
    /// Returs a string representing the structure of the tree showing the keys in each node
    pub async fn print(&self) -> Result<String, HyperbeeError> {
        self.tree.print().await
    }

    /// Get the value corresponding to the provided `key` from the Hyperbee
    /// # Errors
    /// When `Hyperbee.get_root` fails
    pub async fn get(&self, key: &[u8]) -> Result<Option<(u64, Option<Vec<u8>>)>, HyperbeeError> {
        self.tree.get(key).await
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
        self.tree.put(key, value).await
    }

    /// Like [`Hyperbee::put`] but takes a `compare_and_swap` function.
    /// The `compared_and_swap` function is called with the old key (if present), and the new key.
    /// The new key is only inserted if `compare_and_swap` returns true.
    /// Returs two `Option<u64>`s. The first is the old key, the second is the new key.
    pub async fn put_compare_and_swap(
        &self,
        key: &[u8],
        value: Option<&[u8]>,
        cas: impl FnOnce(Option<&KeyValueData>, &KeyValueData) -> bool,
    ) -> Result<(Option<u64>, Option<u64>), HyperbeeError> {
        self.tree.put_compare_and_swap(key, value, cas).await
    }

    /// Delete the given key from the tree.
    /// Returns the `seq` from the key if it was deleted.
    pub async fn del(&self, key: &[u8]) -> Result<Option<u64>, HyperbeeError> {
        self.tree.del(key).await
    }

    /// Like [`Hyperbee::del`] but takes a `compare_and_swap` function.
    /// Before deleting the function is called with existing key's [`KeyValueData`].
    /// The key is only deleted if `compare_and_swap` returs true.
    /// Returns the `bool` representing the result of `compare_and_swap`, and the `seq` for the
    /// key.
    pub async fn del_compare_and_swap(
        &self,
        key: &[u8],
        cas: impl FnOnce(&KeyValueData) -> bool,
    ) -> Result<Option<(bool, u64)>, HyperbeeError> {
        self.tree.del_compare_and_swap(key, cas).await
    }

    /// Start a [`Batch`]: changes staged in memory, then appended all at once by
    /// [`Batch::commit`].
    pub fn batch(&self) -> Batch {
        Batch::new(self.tree.batch())
    }

    /// This bee as it was at `version`, what [`Hyperbee::version`] returned then. It reads like any
    /// other, cannot be changed, and later changes to this one do not affect it. JS
    /// `bee.checkout(version)`.
    ///
    /// Reading a version that has not been written yet, or not replicated, waits for it.
    ///
    /// A [`Batch`] makes one version, however many blocks it appends. Reading a version in between,
    /// such as from the `seq` of one of its keys, is an error or finds only some of the keys.
    pub fn checkout(&self, version: u64) -> Hyperbee {
        Hyperbee {
            tree: Arc::new(self.tree.checkout(version)),
        }
    }

    /// What changed from this bee as it was at `version_before` to as it is now: each key in `range`
    /// that was added, deleted or put again, ordered by key. A key put again with the value it had
    /// counts as changed. JS `bee.createDiffStream(version, range)`, where `left` is after and
    /// `right` before.
    ///
    /// Only the parts of the two trees that differ are read, so this is fast when little changed,
    /// also if the blocks are yet to be downloaded.
    ///
    /// Later changes do not affect the stream. To compare with a version other than the latest, use
    /// its [checkout](Hyperbee::checkout), which also says which versions there are. It can be the
    /// older of the two, so that what was added since is deleted.
    pub fn diff(
        &self,
        version_before: u64,
        range: impl RangeBounds<Vec<u8>>,
    ) -> impl Stream<Item = Result<Difference, HyperbeeError>> + Send + 'static {
        let range = (range.start_bound().cloned(), range.end_bound().cloned());
        let blocks = self.tree.blocks.clone();
        diff(blocks, version_before, self.version(), range)
    }

    /// Wait for keys in `range` to change, from now on. Each time some have, the stream yields the
    /// versions before and after. JS `bee.watch(range)`.
    ///
    /// For what changed, use `bee.checkout(change.after).diff(change.before, range)`.
    ///
    /// Changes made since the stream was last polled come as one, and not at all if they cancel
    /// out. A bee written elsewhere is seen to change when it is replicated, for which something
    /// must poll the connection. The stream ends after an error.
    /// # Errors
    /// when this is a [checkout](Hyperbee::checkout), which never changes
    pub fn watch(
        &self,
        range: impl RangeBounds<Vec<u8>>,
    ) -> Result<
        impl Stream<Item = Result<VersionChange, HyperbeeError>> + Send + 'static,
        HyperbeeError,
    > {
        let range = (range.start_bound().cloned(), range.end_bound().cloned());
        watch(self.tree.blocks.clone(), range)
    }

    /// Whether this can be changed: its core is writable and it is not a
    /// [checkout](Hyperbee::checkout). JS `bee.writable`.
    pub fn is_writable(&self) -> bool {
        self.core().info().writeable && !self.tree.blocks.is_checkout()
    }

    /// Create a new tree with all it's operation's prefixed by the provided `prefix`.
    pub fn sub(&self, prefix: &[u8], config: PrefixedConfig) -> Prefixed {
        Prefixed::new(prefix, self.tree.clone(), config)
    }

    /// Traverse the tree based on the given [`TraverseConfig`]. An error ends the stream.
    pub async fn traverse<'a>(
        &self,
        conf: TraverseConfig,
    ) -> Result<impl Stream<Item = KeyDataResult> + Send + 'a, HyperbeeError> {
        self.tree.traverse(conf).await
    }

    /// Create a [`Hyperbee`] from a storage directory
    /// # Panics
    /// when storage path is incorrect
    /// when Hypercore fails to build
    /// when Blocks fails to build
    ///
    /// # Errors
    /// when Hyperbee fails to build
    pub async fn from_storage_dir<T: AsRef<Path>>(
        path_to_storage_dir: T,
    ) -> Result<Hyperbee, HyperbeeError> {
        Self::from_tree(Tree::from_storage_dir(path_to_storage_dir).await?)
    }

    /// Create a [`Hyperbee`] in RAM
    pub async fn from_ram() -> Result<Hyperbee, HyperbeeError> {
        Self::from_tree(Tree::from_ram().await?)
    }

    /// Helper for creating a [`Hyperbee`] from a [`hypercore::Hypercore`]
    pub fn from_hypercore<T: Into<Hypercore>>(hypercore: T) -> Result<Self, HyperbeeError> {
        Self::from_tree(Tree::from_hypercore(hypercore)?)
    }

    fn from_tree(tree: Tree) -> Result<Self, HyperbeeError> {
        Ok(HyperbeeBuilder::default().tree(Arc::new(tree)).build()?)
    }
}
