use derive_builder::Builder;
use futures_lite::{Stream, StreamExt};
use hypercore::{AppendOutcome, Hypercore, HypercoreBuilder, Storage};
use prost::Message;

use crate::{
    blocks::{Blocks, BlocksBuilder},
    error::HyperbeeError,
    messages::{header::Metadata, Header},
    nearest_node,
    traverse::{KeyDataResult, Traverse, TraverseConfig},
    SharedNode, PROTOCOL,
};
use std::{
    fmt::Debug,
    path::{Path, PathBuf},
    sync::Arc,
};

/// A key/value store built on [`hypercore::Hypercore`]. It uses an append only
/// [B-Tree](https://en.wikipedia.org/wiki/B-tree) and is compatible with the [JavaScript Hyperbee
/// library](https://docs.pears.com/building-blocks/hyperbee).
#[derive(Debug, Builder)]
#[builder(pattern = "owned", derive(Debug))]
pub struct Tree {
    pub blocks: Arc<Blocks>,
}

impl Tree {
    /// Get the underlying [`Hypercore`]
    pub fn core(&self) -> &Hypercore {
        self.blocks.core()
    }

    /// The number of blocks in the hypercore.
    /// The first block is always the header block so:
    /// `version` would be the `seq` of the next block
    /// `version - 1` is most recent block
    /// In a batch, this counts the staged blocks.
    pub fn version(&self) -> u64 {
        self.blocks.length()
    }

    /// A tree on the same core whose changes are staged until [`Tree::append_staged`].
    pub(crate) fn batch(&self) -> Tree {
        Tree {
            blocks: Arc::new(self.blocks.for_batch()),
        }
    }

    /// This tree as it was at `version`, see [`Hyperbee::checkout`](crate::Hyperbee::checkout).
    pub(crate) fn checkout(&self, version: u64) -> Tree {
        Tree {
            blocks: Arc::new(self.blocks.for_checkout(version)),
        }
    }

    /// Append the changes staged in a batch, all at once.
    pub(crate) async fn append_staged(&self) -> Result<(), HyperbeeError> {
        let _writing = self.blocks.lock_for_writing().await?;
        self.blocks.append_staged().await
    }
    /// Gets the root of the tree.
    /// When `ensure_header == true` write the hyperbee header onto the hypercore if it does not exist.
    pub(crate) async fn get_root(
        &self,
        ensure_header: bool,
    ) -> Result<Option<SharedNode>, HyperbeeError> {
        let version = self.version();
        if version <= 1 {
            if version == 0 && ensure_header {
                self.ensure_header().await?;
            }
            return Ok(None);
        }
        let root = self.blocks.get(version - 1).await?.get_tree_node(0)?;
        Ok(Some(root))
    }

    #[cfg(feature = "debug")]
    pub async fn height(&self) -> Result<usize, HyperbeeError> {
        let Some(root) = self.get_root(false).await? else {
            // When there is no root, return zero.
            // TODO Should we also return zero when there is a root, but it is empty?
            // We currently return `1`.
            return Ok(0);
        };

        crate::height(&root).await
    }

    /// Get the value corresponding to the provided `key` from the Hyperbee
    /// # Errors
    /// When `Hyperbee.get_root` fails
    pub async fn get(&self, key: &[u8]) -> Result<Option<(u64, Option<Vec<u8>>)>, HyperbeeError> {
        let node = match self.get_root(false).await? {
            None => return Ok(None),
            Some(node) => node,
        };
        let (matched, path) = nearest_node(node, key).await?;
        if matched.is_some() {
            let (node, key_index) = path
                .last()
                .expect("Since `matched` was true, there must be at least one node in `path`");
            let kv = crate::get_key_value(node, *key_index).await?;
            return Ok(Some((kv.seq, kv.value)));
        }
        Ok(None)
    }

    /// Ensure the tree has a header
    async fn ensure_header(&self) -> Result<bool, HyperbeeError> {
        match self.append_header(None).await {
            Ok(_) => Ok(true),
            Err(e) => match e {
                HyperbeeError::HeaderAlreadyExists => Ok(false),
                other_errors => Err(other_errors),
            },
        }
    }

    /// The header, the core's first block.
    pub async fn get_header(&self) -> Result<Header, HyperbeeError> {
        let block = self
            .core()
            .get(0)
            .await?
            .ok_or(HyperbeeError::NoBlockAtSeqError(0))?;
        Ok(Header::decode(&block[..])?)
    }

    /// Create the header for the Hyperbee. This must be done before writing anything else to the
    /// tree.
    pub async fn create_header(
        &self,
        metadata: Option<Metadata>,
    ) -> Result<AppendOutcome, HyperbeeError> {
        let _writing = self.blocks.lock_for_writing().await?;
        self.append_header(metadata).await
    }

    /// [`Tree::create_header`] for a caller that holds the write lock.
    async fn append_header(
        &self,
        metadata: Option<Metadata>,
    ) -> Result<AppendOutcome, HyperbeeError> {
        if self.blocks.info().length != 0 {
            return Err(HyperbeeError::HeaderAlreadyExists);
        }
        let header = Header {
            protocol: PROTOCOL.to_string(),
            metadata,
        };
        let mut buf = Vec::with_capacity(header.encoded_len());
        header
            .encode(&mut buf)
            .map_err(HyperbeeError::HeaderEncodingError)?;
        self.blocks.append(&buf).await
    }

    #[cfg(feature = "debug")]
    /// Returs a string representing the structure of the tree showing the keys in each node
    pub async fn print(&self) -> Result<String, HyperbeeError> {
        let root = self
            .get_root(false)
            .await?
            .ok_or(HyperbeeError::NoRootError)?;
        let out = crate::traverse::print(root).await?;
        Ok(out)
    }

    /// Traverse the tree based on the given [`TraverseConfig`]. Yields an empty stream when the
    /// tree has no root yet (i.e. it is empty), matching [`Tree::get`]'s handling of that case.
    /// An error ends the stream.
    pub async fn traverse<'a>(
        &self,
        conf: TraverseConfig,
    ) -> Result<impl Stream<Item = KeyDataResult> + Send + 'a, HyperbeeError> {
        let stream: std::pin::Pin<Box<dyn Stream<Item = KeyDataResult> + Send + 'a>> = match self
            .get_root(false)
            .await?
        {
            Some(root) => Box::pin(Traverse::new(root, conf).map(move |kv_and_node| kv_and_node.0)),
            None => Box::pin(futures_lite::stream::empty()),
        };
        Ok(stream)
    }

    pub async fn from_storage_dir<T: AsRef<Path>>(
        path_to_storage_dir: T,
    ) -> Result<Tree, HyperbeeError> {
        let p: PathBuf = path_to_storage_dir.as_ref().to_owned();
        let storage = Storage::new_disk(&p, false).await?;
        let hc = HypercoreBuilder::new(storage).build().await?;
        let blocks = BlocksBuilder::default().core(hc).build()?;
        Self::from_blocks(blocks)
    }
    pub async fn from_ram() -> Result<Tree, HyperbeeError> {
        let hc = HypercoreBuilder::new(Storage::new_memory().await?)
            .build()
            .await?;
        let blocks = BlocksBuilder::default().core(hc).build()?;
        Self::from_blocks(blocks)
    }

    pub fn from_hypercore<T: Into<Hypercore>>(hypercore: T) -> Result<Self, HyperbeeError> {
        let blocks = BlocksBuilder::default().core(hypercore.into()).build()?;
        Self::from_blocks(blocks)
    }

    fn from_blocks(blocks: Blocks) -> Result<Self, HyperbeeError> {
        Ok(TreeBuilder::default().blocks(Arc::new(blocks)).build()?)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use futures::future::join_all;
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn from_hc() -> Result<(), HyperbeeError> {
        let hc = HypercoreBuilder::new(Storage::new_memory().await?)
            .build()
            .await?;
        let tree = Tree::from_hypercore(hc)?;
        assert_eq!((None, 1), tree.put(b"hello", Some(b"world")).await?);
        assert_eq!(
            tree.get(b"hello").await?,
            Some((1u64, Some(b"world".into())))
        );
        Ok(())
    }

    #[tokio::test]
    async fn get_header_returns_the_metadata_it_was_created_with() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        let metadata = Metadata {
            content_feed: Some(vec![7; 32]),
            user_data: None,
        };
        tree.create_header(Some(metadata.clone())).await?;
        let header = tree.get_header().await?;
        assert_eq!(header.protocol, PROTOCOL);
        assert_eq!(header.metadata, Some(metadata));
        Ok(())
    }

    /// An empty tree has no root. `traverse` should yield an empty stream in that case, matching
    /// `get`'s handling of the same situation (`Ok(None)`), rather than returning `NoRootError`.
    #[tokio::test]
    async fn traverse_on_empty_tree_yields_empty_stream() -> Result<(), HyperbeeError> {
        let hc = HypercoreBuilder::new(Storage::new_memory().await?)
            .build()
            .await?;
        let tree = Tree::from_hypercore(hc)?;
        let mut stream = Box::pin(tree.traverse(TraverseConfig::default()).await?);
        assert!(stream.next().await.is_none());
        Ok(())
    }
    #[cfg(feature = "debug")]
    #[tokio::test]
    async fn height_zero() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        assert_eq!(tree.height().await?, 0);

        tree.put(b"foo", None).await?;
        assert_eq!(tree.height().await?, 1);
        tree.del(b"foo").await?;
        // one reason to remove this method from public API. Should the empty root node ad to the height? It does.
        assert_eq!(tree.height().await?, 1);
        Ok(())
    }

    /// A traversal yields the tree as it was when it started, whatever changes while it runs.
    #[tokio::test]
    async fn changes_do_not_affect_a_running_traversal() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        let key = |i: i32| format!("{i:03}").into_bytes();
        for i in (0..200).step_by(2) {
            tree.put(&key(i), Some(b"old")).await?;
        }
        let mut stream = Box::pin(tree.traverse(TraverseConfig::default()).await?);
        for i in 0..100 {
            let data = stream.next().await.expect("a key is missing")?;
            assert_eq!(data.key, key(i * 2));
            assert_eq!(data.value.as_deref(), Some(&b"old"[..]));
            tree.put(&key(199 - i), Some(b"new")).await?;
            tree.del(&key(i + 1)).await?;
        }
        assert!(stream.next().await.is_none());
        Ok(())
    }

    /// On disk, where a change pauses part way for the others to run.
    #[tokio::test]
    async fn changes_at_the_same_time_queue() -> Result<(), Box<dyn std::error::Error>> {
        let storage_dir = tempfile::tempdir()?;
        let tree = Tree::from_storage_dir(&storage_dir).await?;
        // Starts with no header, which the first change writes.
        let keys: Vec<String> = (0..50).map(|i| format!("{i:02}")).collect();
        let puts = keys
            .iter()
            .map(|key| tree.put(key.as_bytes(), Some(b"put")));
        for result in join_all(puts).await {
            result?;
        }
        let dels = keys[..25].iter().map(|key| tree.del(key.as_bytes()));
        for result in join_all(dels).await {
            assert!(result?.is_some());
        }

        let reopened = Tree::from_hypercore(tree.core().clone())?;
        crate::test::check_tree(&reopened).await?;
        for (i, key) in keys.iter().enumerate() {
            let found = reopened.get(key.as_bytes()).await?;
            assert_eq!(found.is_some(), i >= 25, "{key}");
        }
        Ok(())
    }

    /// Each version of a tree that grows and shrinks, compared with a map changed the same way.
    #[tokio::test]
    async fn a_checkout_reads_the_tree_as_it_was_at_any_version() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        let mut expected: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
        // Nothing yet, and just the header.
        let mut versions = vec![(0, expected.clone()), (1, expected.clone())];
        for i in 0..400u64 {
            let key = format!("{:02}", (i * 37) % 80).into_bytes();
            if i % 3 == 2 {
                if tree.del(&key).await?.is_some() {
                    expected.remove(&key);
                }
            } else {
                let (_, seq) = tree.put(&key, None).await?;
                expected.insert(key, seq);
            }
            versions.push((tree.version(), expected.clone()));
        }

        // Through the cache the changes filled, then from the core.
        for tree in [&tree, &Tree::from_hypercore(tree.core().clone())?] {
            for (version, expected) in &versions {
                let checkout = tree.checkout(*version);
                assert_eq!(checkout.version(), *version);
                let found: BTreeMap<Vec<u8>, u64> = checkout
                    .traverse(TraverseConfig::default())
                    .await?
                    .map(|data| data.map(|data| (data.key, data.seq)))
                    .try_collect()
                    .await?;
                assert_eq!(&found, expected, "version {version}");
                let missing = checkout.get(b"missing").await?;
                assert_eq!(missing, None);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_checkout_cannot_be_changed() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        tree.put(b"key", Some(b"1")).await?;
        let version = tree.version();
        for checkout in [tree.checkout(version), tree.checkout(version).batch()] {
            for result in [
                checkout.put(b"key", None).await.map(drop),
                checkout.del(b"key").await.map(drop),
                checkout.create_header(None).await.map(drop),
            ] {
                assert!(matches!(result, Err(HyperbeeError::CheckoutIsReadOnly)));
            }
        }
        assert_eq!(tree.version(), version);
        Ok(())
    }

    #[tokio::test]
    async fn a_checkout_of_a_later_version_waits_for_it() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        tree.put(b"a", None).await?;
        let checkout = tree.checkout(tree.version() + 1);
        let (found, put) = tokio::join!(checkout.get(b"b"), tree.put(b"b", None));
        put?;
        assert!(found?.is_some());
        Ok(())
    }

    /// With a tree of several levels, whose newest block is stored but not the rest: getting a key and
    /// traversing both fail while going down it, and the header is gone too.
    #[tokio::test]
    async fn a_missing_block_is_an_error_if_gets_are_offline() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        for number in 0..100 {
            tree.put(format!("{number:02}").as_bytes(), None).await?;
        }
        let stored = Tree::from_hypercore(tree.core().with_get_offline())?;
        assert!(stored.get(b"00").await?.is_some());

        let newest = tree.version() - 1;
        tree.core().clone().clear(0, newest).await?;
        // Without what the reads above cached.
        let stored = Tree::from_hypercore(tree.core().with_get_offline())?;
        let reading = async {
            let error = stored.get(b"00").await.expect_err("its block is gone");
            assert!(error.is_block_not_stored(), "getting: {error}");
            let traversed: Vec<_> = stored
                .traverse(TraverseConfig::default())
                .await?
                .collect()
                .await;
            let [Err(error)] = &traversed[..] else {
                panic!("not one error: {traversed:?}");
            };
            assert!(error.is_block_not_stored(), "traversing: {error}");
            let error = stored.get_header().await.expect_err("its block is gone");
            assert!(error.is_block_not_stored(), "the header: {error}");
            Ok(())
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), reading)
            .await
            .expect("it does not wait")
    }

    /// The keys before what cannot be read are yielded, then the error, and none of the keys after.
    #[tokio::test]
    async fn a_traversal_ends_after_its_first_error() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        let keys: Vec<_> = (0..100).map(|n| format!("{n:02}").into_bytes()).collect();
        for key in &keys {
            tree.put(key, None).await?;
        }
        let (seq, _) = tree.get(b"50").await?.expect("it was put");
        tree.core().clone().clear(seq, seq + 1).await?;
        let stored = Tree::from_hypercore(tree.core().with_get_offline())?;
        let mut stream = Box::pin(stored.traverse(TraverseConfig::default()).await?);
        let mut traversed = vec![];
        let error = loop {
            match stream.next().await.expect("a block is gone") {
                Ok(key_value) => traversed.push(key_value.key),
                Err(error) => break error,
            }
        };
        assert!(error.is_block_not_stored(), "{error}");
        assert!(!traversed.is_empty());
        assert!(keys[..50].starts_with(&traversed));
        assert!(stream.next().await.is_none());
        assert!(stream.next().await.is_none(), "it stays ended");
        Ok(())
    }

    /// It is polled again only when something may have changed, not all the time.
    #[tokio::test]
    async fn a_traversal_waiting_for_a_block_is_rarely_polled() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        for number in 0..100 {
            tree.put(format!("{number:02}").as_bytes(), None).await?;
        }
        let newest = tree.version() - 1;
        tree.core().clone().clear(0, newest).await?;
        // Without what the puts cached.
        let waiting = Tree::from_hypercore(tree.core().clone())?;
        let mut stream = Box::pin(waiting.traverse(TraverseConfig::default()).await?);
        let mut number_of_polls = 0;
        let next = std::future::poll_fn(|cx| {
            number_of_polls += 1;
            stream.as_mut().poll_next(cx)
        });
        let result = tokio::time::timeout(std::time::Duration::from_millis(200), next).await;
        assert!(result.is_err(), "no one has the block");
        assert!(number_of_polls < 10, "polled {number_of_polls} times");
        Ok(())
    }

    /// Also when it ends at a key past its bound, before the end of the tree.
    #[tokio::test]
    async fn a_traversal_stays_ended() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        for number in 0..100 {
            tree.put(format!("{number:02}").as_bytes(), None).await?;
        }
        let up_to_10 = TraverseConfig {
            max_value: crate::traverse::LimitValue::Finite(b"10".to_vec()),
            ..TraverseConfig::default()
        };
        for (config, number_of_keys) in [(TraverseConfig::default(), 100), (up_to_10, 11)] {
            let mut stream = Box::pin(tree.traverse(config).await?);
            for _ in 0..number_of_keys {
                stream.next().await.expect("a key")?;
            }
            assert!(stream.next().await.is_none());
            assert!(stream.next().await.is_none(), "it stays ended");
        }
        Ok(())
    }

    /// No one block of a batch has a whole tree but the last.
    #[tokio::test]
    async fn a_checkout_of_a_version_inside_a_batch_is_an_error() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        let batch = tree.batch();
        for key in [b"a", b"b", b"c"] {
            batch.put(key, None).await?;
        }
        batch.append_staged().await?;
        assert!(matches!(
            tree.checkout(2).get(b"a").await,
            Err(HyperbeeError::NoTreeNodeInBlock { offset: 0 })
        ));
        assert!(tree.checkout(4).get(b"a").await?.is_some());
        Ok(())
    }
}
