use std::{
    collections::BTreeMap,
    fmt::Debug,
    ops::Range,
    sync::{self, Arc},
};

use derive_builder::Builder;
use hypercore::{AppendOutcome, Hypercore};
use prost::{bytes::Buf, DecodeError, Message};
use tokio::sync::{Mutex, MutexGuard};
use tracing::trace;

use crate::{
    changes::Changes,
    messages::{Node as NodeSchema, YoloIndex},
    Child, HyperbeeError, KeyValue, Node, SharedNode,
};

#[derive(Builder, Debug)]
#[builder(derive(Debug))]
/// Interface to the underlying Hypercore
pub struct Blocks {
    #[builder(default)]
    // TODO make the cache smarter. Allow setting max size and strategy
    cache: Arc<sync::RwLock<BTreeMap<u64, Arc<BlockEntry>>>>,
    #[builder(setter(custom))]
    core: Hypercore,
    /// When true, [`Blocks::add_changes`] stages blocks instead of appending them, and
    /// [`Blocks::append_staged`] appends them all at once. Set for a [`Batch`](crate::Batch).
    #[builder(setter(skip))]
    is_batch: bool,
    /// Blocks staged in a batch and not appended yet, oldest first, with their `seq`s. Each is
    /// also in `cache`, so later changes in the batch read it like any other block.
    #[builder(setter(skip))]
    staged: sync::Mutex<Vec<(u64, Arc<BlockEntry>)>>,
    /// When set, the tree is read as it was when the core had this length, and cannot be changed.
    #[builder(setter(skip))]
    checkout_length: Option<u64>,
    /// Held by each change from reading the tree until it is appended or staged, so that changes at
    /// the same time queue rather than build on the same tree. Batches share their tree's.
    #[builder(setter(skip))]
    write_lock: Arc<Mutex<()>>,
}

impl BlocksBuilder {
    pub fn core<T: Into<Hypercore>>(mut self, core: T) -> Self {
        self.core = Some(core.into());
        self
    }
}

impl Blocks {
    /// Get the underlying [`Hypercore`]
    pub fn core(&self) -> &Hypercore {
        &self.core
    }

    /// Get a BlockEntry for the given `seq`, waiting for the block if it is not stored locally
    /// (hypercore's `get` waits for replication, like JS). On a reader with no peer that has the
    /// block, this waits indefinitely.
    /// # Errors
    /// when the data in the Hypercore block cannot be decoded
    #[tracing::instrument(skip(self))]
    pub async fn get(self: &Arc<Self>, seq: u64) -> Result<Arc<BlockEntry>, HyperbeeError> {
        if let Some(block) = self.get_from_cache(seq) {
            trace!("from cache");
            Ok(block)
        } else {
            trace!("from Hypercore");
            let block_entry = self
                .get_from_core(seq)
                .await?
                .ok_or(HyperbeeError::NoBlockAtSeqError(seq))?;
            let block_entry = Arc::new(block_entry);
            self.cache.write().unwrap().insert(seq, block_entry.clone());
            Ok(block_entry)
        }
    }
    #[cfg(test)]
    pub fn number_of_cached_blocks(&self) -> usize {
        self.cache.read().unwrap().len()
    }

    fn get_from_cache(&self, seq: u64) -> Option<Arc<BlockEntry>> {
        self.cache.read().unwrap().get(&seq).cloned()
    }

    async fn get_from_core(
        self: &Arc<Self>,
        seq: u64,
    ) -> Result<Option<BlockEntry>, HyperbeeError> {
        match self.core.get(seq).await? {
            Some(core_block) => {
                let node = NodeSchema::decode(&core_block[..])?;
                Ok(Some(BlockEntry::new(node, self)?))
            }
            None => Ok(None),
        }
    }

    pub fn info(&self) -> hypercore::Info {
        self.core.info()
    }

    /// The same blocks as when the core's length was `length`. Blocks are only ever added, so the
    /// cache is shared.
    pub fn for_checkout(&self, length: u64) -> Self {
        Blocks {
            cache: self.cache.clone(),
            core: self.core.clone(),
            is_batch: false,
            staged: Default::default(),
            checkout_length: Some(length),
            write_lock: self.write_lock.clone(),
        }
    }

    pub fn is_checkout(&self) -> bool {
        self.checkout_length.is_some()
    }

    /// Wait for other changes to finish, and keep more from starting until the result is dropped.
    /// # Errors
    /// when this is a checkout
    pub async fn lock_for_writing(&self) -> Result<MutexGuard<'_, ()>, HyperbeeError> {
        if self.is_checkout() {
            return Err(HyperbeeError::CheckoutIsReadOnly);
        }
        Ok(self.write_lock.lock().await)
    }

    /// The number of blocks, counting staged ones: the `seq` of the next block. For a checkout, the
    /// length it was made with.
    ///
    /// Once a block is staged, this follows the staged blocks, not the core, so a batch keeps
    /// reading its own tree even if something else appends; staging or appending then fails.
    pub fn length(&self) -> u64 {
        let staged = self.staged.lock().unwrap();
        match staged.first() {
            Some(&(first_seq, _)) => first_seq + staged.len() as u64,
            None => self
                .checkout_length
                .unwrap_or_else(|| self.core.info().length),
        }
    }

    pub async fn append(&self, value: &[u8]) -> Result<AppendOutcome, HyperbeeError> {
        Ok(self.core.append(value).await?)
    }

    /// Blocks for a [`Batch`](crate::Batch) on the same core, with a cache of their own: the
    /// batch changes its nodes in place, and nothing outside it should see that before the
    /// batch is appended.
    pub fn for_batch(&self) -> Self {
        Blocks {
            cache: Default::default(),
            core: self.core.clone(),
            is_batch: true,
            staged: Default::default(),
            checkout_length: self.checkout_length,
            write_lock: self.write_lock.clone(),
        }
    }

    #[tracing::instrument(skip(self, changes))]
    /// Commit [`Changes`](crate::changes::Changes) to the Hypercore, or, in a batch, stage them
    /// until [`Blocks::append_staged`].
    pub async fn add_changes(&self, changes: Changes) -> Result<(), HyperbeeError> {
        let Changes {
            key,
            value,
            nodes,
            seq,
        } = changes;
        trace!("Adding changes with # nodes [{}]", nodes.len());
        let root = nodes
            .last()
            .expect("changes always include the new root")
            .clone();
        let nodes = lay_out_nodes(seq, root, &[&nodes])
            .pop()
            .expect("one block in, one block out");
        let entry = Arc::new(BlockEntry { nodes, key, value });
        if !self.is_batch {
            return self.append_blocks(seq, &[entry]).await;
        }
        let mut staged = self.staged.lock().unwrap();
        if let Some(&(first_seq, _)) = staged.first() {
            check_core_length(&self.core, first_seq)?;
        }
        self.cache.write().unwrap().insert(seq, entry.clone());
        staged.push((seq, entry));
        Ok(())
    }

    /// Append every staged block in one atomic append.
    /// # Errors
    /// when something else appended to the core since the first block was staged
    pub async fn append_staged(&self) -> Result<(), HyperbeeError> {
        let staged = std::mem::take(&mut *self.staged.lock().unwrap());
        let Some(&(first_seq, _)) = staged.first() else {
            return Ok(());
        };
        let entries: Vec<Arc<BlockEntry>> = staged.into_iter().map(|(_, entry)| entry).collect();
        self.append_blocks(first_seq, &entries).await
    }

    /// Encode `entries`, the blocks from `first_seq` on, and append them in one append.
    async fn append_blocks(
        &self,
        first_seq: u64,
        entries: &[Arc<BlockEntry>],
    ) -> Result<(), HyperbeeError> {
        check_core_length(&self.core, first_seq)?;
        let final_root = entries
            .last()
            .expect("there is at least one block to append")
            .nodes[0]
            .clone();
        let nodes_per_block: Vec<&[SharedNode]> =
            entries.iter().map(|entry| &entry.nodes[..]).collect();
        let laid_out_nodes_per_block = lay_out_nodes(first_seq, final_root, &nodes_per_block);
        let mut encoded_blocks = Vec::with_capacity(entries.len());
        for (entry, nodes) in entries.iter().zip(&laid_out_nodes_per_block) {
            encoded_blocks.push(encode_block(&entry.key, entry.value.as_deref(), nodes)?);
        }
        self.core.append_batch(&encoded_blocks).await?;
        Ok(())
    }
}

/// Fails if the core's length is not `expected_length`, which means something else appended to
/// it while blocks were being staged for the `seq`s from `expected_length` on.
fn check_core_length(core: &Hypercore, expected_length: u64) -> Result<(), HyperbeeError> {
    let actual_length = core.info().length;
    if actual_length != expected_length {
        return Err(HyperbeeError::CoreChangedWhileStaging {
            expected_length,
            actual_length,
        });
    }
    Ok(())
}

/// Encode one Hyperbee block: a key, its value, and the tree nodes written with it.
fn encode_block(
    key: &[u8],
    value: Option<&[u8]>,
    nodes: &[SharedNode],
) -> Result<Vec<u8>, HyperbeeError> {
    let levels = nodes
        .iter()
        .map(|node| node.read().unwrap().to_level())
        .collect();
    let index = YoloIndex { levels };
    let mut index_buf = Vec::with_capacity(index.encoded_len());
    YoloIndex::encode(&index, &mut index_buf).map_err(HyperbeeError::YoloIndexEncodingError)?;

    let node_schema = NodeSchema {
        key: key.to_vec(),
        value: value.map(<[u8]>::to_vec),
        index: index_buf,
    };
    let mut node_schema_buf = Vec::with_capacity(node_schema.encoded_len());
    NodeSchema::encode(&node_schema, &mut node_schema_buf)
        .map_err(HyperbeeError::NodeEncodingError)?;
    Ok(node_schema_buf)
}

/// The children of `node` that point into the blocks being written, `staged_seqs`, as
/// `(node, child index)`. Reversed, because they go on a stack and should pop in order.
fn children_in_staged_blocks(
    node: &SharedNode,
    staged_seqs: &Range<u64>,
) -> Vec<(SharedNode, usize)> {
    node.read()
        .unwrap()
        .children
        .iter()
        .enumerate()
        .filter(|(_, child)| staged_seqs.contains(&child.seq))
        .rev()
        .map(|(child_index, _)| (node.clone(), child_index))
        .collect()
}

/// Lay out the nodes of the blocks from `first_seq` on for writing, given the tree's `root`
/// and each block's nodes, `nodes_per_block`, where a child `(seq, offset)` points to
/// `nodes_per_block[seq - first_seq][offset]`.
///
/// Each block keeps only the nodes the tree still points to, in depth-first order from the
/// root, and the child offsets are updated to match. The root goes first in the last block.
/// For one block this is the order JavaScript Hyperbee writes, so the bytes match:
/// <https://github.com/holepunchto/hyperbee/blob/e1b398f5afef707b73e62f575f2b166bcef1fa34/index.js#L237-L249>
///
/// In a batch, nodes a later block rewrote are dropped from earlier blocks, and so are the
/// roots of all but the last block, as JavaScript Hyperbee's batch does. So a batch writes
/// each changed node once, not once per change.
fn lay_out_nodes(
    first_seq: u64,
    root: SharedNode,
    nodes_per_block: &[&[SharedNode]],
) -> Vec<Vec<SharedNode>> {
    let staged_seqs = first_seq..first_seq + nodes_per_block.len() as u64;
    let mut laid_out_nodes_per_block = vec![Vec::new(); nodes_per_block.len()];
    let mut child_stack = children_in_staged_blocks(&root, &staged_seqs);
    laid_out_nodes_per_block
        .last_mut()
        .expect("there is at least one block")
        .push(root);

    while let Some((parent, child_index)) = child_stack.pop() {
        let Child { seq, offset } = parent.read().unwrap().children[child_index].clone();
        let block_index = (seq - first_seq) as usize;
        let child_node = nodes_per_block[block_index][offset as usize].clone();
        let laid_out_nodes = &mut laid_out_nodes_per_block[block_index];
        parent.write().unwrap().children[child_index].offset = laid_out_nodes.len() as u64;
        child_stack.append(&mut children_in_staged_blocks(&child_node, &staged_seqs));
        laid_out_nodes.push(child_node);
    }
    laid_out_nodes_per_block
}

/// Deserialize bytes from a Hypercore block into [`Node`]s.
fn make_node_vec<B: Buf>(buf: B, blocks: &Arc<Blocks>) -> Result<Vec<SharedNode>, DecodeError> {
    Ok(YoloIndex::decode(buf)?
        .levels
        .iter()
        .map(|level| {
            let keys = level.keys.iter().map(|k| KeyValue::new(*k)).collect();
            let mut children = vec![];
            for i in (0..(level.children.len())).step_by(2) {
                children.push(Child::new(level.children[i], level.children[i + 1]));
            }
            Arc::new(sync::RwLock::new(Node::new(keys, children, blocks.clone())))
        })
        .collect())
}

/// A "block" from a [`Hypercore`](hypercore::Hypercore) deserialized into the form used in
/// Hyperbee
pub(crate) struct BlockEntry {
    /// Pointers::new(NodeSchema::new(hypercore.get(seq)).index))
    nodes: Vec<SharedNode>,
    /// NodeSchema::new(hypercore.get(seq)).key
    pub key: Vec<u8>,
    /// NodeSchema::new(hypercore.get(seq)).value
    pub value: Option<Vec<u8>>,
}

impl BlockEntry {
    fn new(entry: NodeSchema, blocks: &Arc<Blocks>) -> Result<Self, HyperbeeError> {
        Ok(BlockEntry {
            nodes: make_node_vec(&entry.index[..], blocks)?,
            key: entry.key,
            value: entry.value,
        })
    }

    /// Get a copy of the [`Node`] at `offset` within the hypercore block.
    ///
    /// A copy, because changes edit the nodes they read: this block is cached and never changes,
    /// and others may be reading it, or still will if the change fails.
    pub fn get_tree_node(&self, offset: u64) -> Result<SharedNode, HyperbeeError> {
        let index = usize::try_from(offset)
            .map_err(|e| HyperbeeError::U64ToUsizeConversionError(offset, e))?;
        let node = self
            .nodes
            .get(index)
            .ok_or(HyperbeeError::NoTreeNodeInBlock { offset })?
            .read()
            .unwrap()
            .clone();
        Ok(Arc::new(sync::RwLock::new(node)))
    }
}

impl Debug for BlockEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BlockEntry {{ ")?;
        let mut nodes = vec![];
        for node in self.nodes.iter() {
            nodes.push(node.try_read().unwrap());
        }
        f.debug_list().entries(nodes).finish()?;
        write!(f, "}}")
    }
}
