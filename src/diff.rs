//! Finding what changed between two versions of a tree, without reading what they share.

use std::{cmp::Ordering, ops::Bound, sync::Arc};

use futures_lite::{future::try_zip, Stream};

use crate::{
    blocks::Blocks, error::HyperbeeError, get_index_of_key, Child, KeyValueData, SharedNode,
};

/// The keys to look at.
pub(crate) type KeyRange = (Bound<Vec<u8>>, Bound<Vec<u8>>);

/// A key that two versions of a [`Hyperbee`](crate::Hyperbee) do not have in common, from
/// [`Hyperbee::diff`](crate::Hyperbee::diff). At least one of the two is there.
#[derive(Debug, Clone)]
pub struct Difference {
    /// What the key was. `None` if it was added.
    pub before: Option<KeyValueData>,
    /// What the key is now. `None` if it was deleted.
    pub after: Option<KeyValueData>,
}

/// Stream the differences between the trees in `blocks` at two versions, ordered by key.
///
/// This goes through both trees in order, side by side. A change rewrites only the nodes from the
/// root to the key it changes, so most of two trees are the same nodes. Where both come to the
/// same one, neither reads it. Mirrors JS `iterators/diff.js`.
pub(crate) fn diff(
    blocks: Arc<Blocks>,
    version_before: u64,
    version_after: u64,
    range: KeyRange,
) -> impl Stream<Item = Result<Difference, HyperbeeError>> + Send {
    let differ = Differ {
        before: Cursor::new(blocks.clone(), version_before, range.clone()),
        after: Cursor::new(blocks, version_after, range),
    };
    futures_lite::stream::try_unfold(differ, |mut differ| async move {
        let difference = differ.next().await?;
        Ok(difference.map(|difference| (difference, differ)))
    })
}

struct Differ {
    before: Cursor,
    after: Cursor,
}

impl Differ {
    async fn next(&mut self) -> Result<Option<Difference>, HyperbeeError> {
        let Self { before, after } = self;
        loop {
            let (next_before, next_after) = match (before.peek(), after.peek()) {
                (None, None) => return Ok(None),
                (next_before, next_after) if next_before == next_after => {
                    before.skip();
                    after.skip();
                    continue;
                }
                next => next,
            };
            // Only keys can be compared, so get to one in both trees.
            match (next_before, next_after) {
                (Some(Item::Subtree(_)), Some(Item::Subtree(_))) => {
                    // Read the one that reaches further, as the other may be a part of it.
                    let (end_before, end_after) =
                        try_zip(before.end_of_subtree(), after.end_of_subtree()).await?;
                    match compare_ends(end_before.as_ref(), end_after.as_ref()) {
                        Ordering::Less => after.read_subtree().await?,
                        Ordering::Greater => before.read_subtree().await?,
                        Ordering::Equal => {
                            try_zip(before.read_subtree(), after.read_subtree()).await?;
                        }
                    }
                    continue;
                }
                (Some(Item::Subtree(_)), _) => {
                    before.read_subtree().await?;
                    continue;
                }
                (_, Some(Item::Subtree(_))) => {
                    after.read_subtree().await?;
                    continue;
                }
                _ => {}
            }
            let (key_before, key_after) = try_zip(before.read_key(), after.read_key()).await?;
            let order = match (&key_before, &key_after) {
                // Past the end of the range.
                (None, None) => continue,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(key_before), Some(key_after)) => key_before.key.cmp(&key_after.key),
            };
            if order.is_le() {
                before.skip();
            }
            if order.is_ge() {
                after.skip();
            }
            return Ok(Some(Difference {
                before: key_before.filter(|_| order.is_le()),
                after: key_after.filter(|_| order.is_ge()),
            }));
        }
    }
}

/// `None` is the end of the tree, so after any key.
fn compare_ends(a: Option<&KeyValueData>, b: Option<&KeyValueData>) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => a.key.cmp(&b.key),
        (a, b) => a.is_none().cmp(&b.is_none()),
    }
}

/// A part of a tree that has not been read yet.
#[derive(Clone, Debug, PartialEq)]
enum Item {
    /// The key whose block has this `seq`.
    Key(u64),
    /// A node, with everything below it.
    Subtree(Child),
}

/// A place in a tree, from which it is read in order, as little at a time as possible.
struct Cursor {
    blocks: Arc<Blocks>,
    range: KeyRange,
    /// What is left of the tree, last to first. What follows a subtree is always a key, the first
    /// after everything in it.
    remaining: Vec<Item>,
    /// Whether the next subtree can have keys from before the range.
    may_start_before_range: bool,
}

impl Cursor {
    fn new(blocks: Arc<Blocks>, version: u64, range: KeyRange) -> Self {
        // Before version 2 there is no block but the header. The root is its block's first node.
        let root = (version > 1).then(|| Item::Subtree(Child::new(version - 1, 0)));
        Self {
            blocks,
            may_start_before_range: range.0 != Bound::Unbounded,
            range,
            remaining: Vec::from_iter(root),
        }
    }

    fn peek(&self) -> Option<&Item> {
        self.remaining.last()
    }

    fn skip(&mut self) {
        self.remaining.pop();
        self.may_start_before_range = false;
    }

    async fn key_value(&self, seq: u64) -> Result<KeyValueData, HyperbeeError> {
        let block = self.blocks.get(seq).await?;
        Ok(KeyValueData {
            seq,
            key: block.key.clone(),
            value: block.value.clone(),
        })
    }

    /// The next key, if that is what is next. Ends the tree if the key is after the range.
    async fn read_key(&mut self) -> Result<Option<KeyValueData>, HyperbeeError> {
        let Some(&Item::Key(seq)) = self.peek() else {
            return Ok(None);
        };
        let key_value = self.key_value(seq).await?;
        let is_in_range = match &self.range.1 {
            Bound::Included(end) => key_value.key <= *end,
            Bound::Excluded(end) => key_value.key < *end,
            Bound::Unbounded => true,
        };
        if !is_in_range {
            self.remaining.clear();
            return Ok(None);
        }
        Ok(Some(key_value))
    }

    /// The first key after the next subtree, or `None` if that is the last of the tree.
    async fn end_of_subtree(&self) -> Result<Option<KeyValueData>, HyperbeeError> {
        match self.remaining.iter().nth_back(1) {
            Some(&Item::Key(seq)) => self.key_value(seq).await.map(Some),
            _ => Ok(None),
        }
    }

    /// Replace the next subtree with the keys and subtrees in its node, leaving out those before
    /// the range.
    async fn read_subtree(&mut self) -> Result<(), HyperbeeError> {
        let Some(Item::Subtree(Child { seq, offset })) = self.peek().cloned() else {
            return Ok(());
        };
        let node = self.blocks.get(seq).await?.get_tree_node(offset)?;
        let first_in_range = self.first_item_in_range(&node).await?;
        self.remaining.pop();
        let node = node.read().unwrap();
        // A node's items are child 0, key 0, child 1, key 1 and so on to its last child. A leaf has
        // no children.
        let items = (first_in_range..=node.keys.len() * 2).filter_map(|item| {
            let index = item / 2;
            if item % 2 == 0 {
                node.children.get(index).cloned().map(Item::Subtree)
            } else {
                Some(Item::Key(node.keys[index].seq))
            }
        });
        let items: Vec<Item> = items.collect();
        self.remaining.extend(items.into_iter().rev());
        Ok(())
    }

    /// The index of the first of `node`'s items that can have keys in the range.
    async fn first_item_in_range(&mut self, node: &SharedNode) -> Result<usize, HyperbeeError> {
        let (Bound::Included(start) | Bound::Excluded(start)) = &self.range.0 else {
            return Ok(0);
        };
        if !self.may_start_before_range {
            return Ok(0);
        }
        let (matched, index) = get_index_of_key(node.clone(), &start[..]).await?;
        if matched.is_none() {
            return Ok(index * 2);
        }
        self.may_start_before_range = false;
        let key_item = index * 2 + 1;
        Ok(match self.range.0 {
            Bound::Excluded(_) => key_item + 1,
            _ => key_item,
        })
    }
}

#[cfg(test)]
mod test {
    use std::collections::BTreeMap;

    use futures_lite::StreamExt;

    use super::*;
    use crate::{test::Rand, tree::Tree};

    type Keys = BTreeMap<Vec<u8>, u64>;
    /// A key, and the `seq` it had before and has after.
    type Seqs = (Vec<u8>, Option<u64>, Option<u64>);

    async fn diff_seqs(
        tree: &Tree,
        before: u64,
        after: u64,
        range: &KeyRange,
    ) -> Result<Vec<Seqs>, HyperbeeError> {
        diff(tree.blocks.clone(), before, after, range.clone())
            .map(|difference| {
                let Difference { before, after } = difference?;
                let key = before.as_ref().or(after.as_ref()).unwrap().key.clone();
                for key_value in before.iter().chain(&after) {
                    assert_eq!(key_value.key, key);
                }
                Ok((key, before.map(|kv| kv.seq), after.map(|kv| kv.seq)))
            })
            .try_collect()
            .await
    }

    fn expected_seqs(before: &Keys, after: &Keys, range: &KeyRange) -> Vec<Seqs> {
        let mut all: BTreeMap<&Vec<u8>, (Option<u64>, Option<u64>)> = BTreeMap::new();
        for (key, seq) in before {
            all.entry(key).or_default().0 = Some(*seq);
        }
        for (key, seq) in after {
            all.entry(key).or_default().1 = Some(*seq);
        }
        use std::ops::RangeBounds;
        all.into_iter()
            .filter(|(key, (before, after))| before != after && range.contains(*key))
            .map(|(key, (before, after))| (key.clone(), before, after))
            .collect()
    }

    fn key(i: usize) -> Vec<u8> {
        format!("{i:03}").into_bytes()
    }

    /// Between versions near each other and far apart, in both directions, of a tree that grows to
    /// three levels and shrinks to nothing, compared with maps changed the same way.
    #[tokio::test]
    async fn finds_every_difference_between_any_versions() -> Result<(), HyperbeeError> {
        const KEYS: usize = 150;
        let tree = Tree::from_ram().await?;
        let mut keys = Keys::new();
        let mut versions = vec![(0, keys.clone())];
        let shuffled = Rand::default().shuffle((0..KEYS).collect());
        for (round, put_every, del_every) in [(0, 1, 3), (1, 2, 5), (2, 7, 1)] {
            for (i, n) in shuffled.iter().enumerate() {
                if i % put_every == 0 {
                    let (_, seq) = tree.put(&key(*n), None).await?;
                    keys.insert(key(*n), seq);
                    versions.push((tree.version(), keys.clone()));
                }
                let deleted = key(shuffled[(i * 7 + round) % KEYS]);
                if i % del_every == 0 && tree.del(&deleted).await?.is_some() {
                    keys.remove(&deleted);
                    versions.push((tree.version(), keys.clone()));
                }
            }
        }

        let ranges: Vec<KeyRange> = vec![
            (Bound::Unbounded, Bound::Unbounded),
            (Bound::Included(key(40)), Bound::Excluded(key(90))),
            (Bound::Excluded(key(40)), Bound::Included(key(90))),
            // Between keys.
            (
                Bound::Excluded(b"0405".to_vec()),
                Bound::Excluded(b"0905".to_vec()),
            ),
            (Bound::Included(key(140)), Bound::Unbounded),
            (Bound::Unbounded, Bound::Included(key(10))),
            (Bound::Included(key(50)), Bound::Included(key(50))),
            (Bound::Included(b"a".to_vec()), Bound::Unbounded),
        ];
        let reopened = Tree::from_hypercore(tree.core().clone())?;
        for (i, (before, keys_before)) in versions.iter().enumerate() {
            for distance in [0, 1, 2, 10, 101, 300] {
                let Some((after, keys_after)) = versions.get(i + distance) else {
                    continue;
                };
                for range in &ranges {
                    let context = format!("{before} and {after} in {range:?}");
                    assert_eq!(
                        diff_seqs(&reopened, *before, *after, range).await?,
                        expected_seqs(keys_before, keys_after, range),
                        "{context}"
                    );
                    assert_eq!(
                        diff_seqs(&reopened, *after, *before, range).await?,
                        expected_seqs(keys_after, keys_before, range),
                        "{context}, backwards"
                    );
                }
            }
        }
        Ok(())
    }

    /// How many blocks it takes to find the differences, with none read before.
    async fn blocks_read(
        tree: &Tree,
        version_before: u64,
        range: KeyRange,
    ) -> Result<usize, HyperbeeError> {
        let reopened = Tree::from_hypercore(tree.core().clone())?;
        diff_seqs(&reopened, version_before, tree.version(), &range).await?;
        Ok(reopened.blocks.number_of_cached_blocks())
    }

    #[tokio::test]
    async fn reads_only_what_differs() -> Result<(), HyperbeeError> {
        const KEYS: usize = 1000;
        let everything = || (Bound::Unbounded, Bound::Unbounded);
        let tree = Tree::from_ram().await?;
        let mut most_for_one_put = 0;
        for n in Rand::default().shuffle((0..KEYS).collect()) {
            let version_before = tree.version();
            tree.put(&key(n), None).await?;
            let blocks_read = blocks_read(&tree, version_before, everything()).await?;
            most_for_one_put = most_for_one_put.max(blocks_read);
        }
        // Including those that split nodes, up to the root.
        assert!(most_for_one_put <= 16, "read {most_for_one_put} blocks");

        // Everything differs, but not everything is in the range.
        let start_of_tree = (Bound::Unbounded, Bound::Included(key(10)));
        let blocks_read = blocks_read(&tree, 0, start_of_tree).await?;
        assert!(blocks_read < 50, "read {blocks_read} blocks");
        Ok(())
    }
}
