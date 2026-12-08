//! Changes staged in memory and appended to the core all at once.

use crate::{error::HyperbeeError, tree::Tree};

/// Changes to a [`Hyperbee`](crate::Hyperbee) staged in memory, then appended to the core all
/// at once by [`Batch::commit`], like JavaScript Hyperbee's `batch()`. Start one with
/// [`Hyperbee::batch`](crate::Hyperbee::batch).
///
/// - **Atomic**: the staged blocks go in one append, so readers see all of the changes or none.
///   Dropping a batch without committing discards its changes.
/// - **Smaller**: each change is still one block, but a block keeps only the tree nodes no later
///   change in the batch rewrote, so a batch of many changes writes each changed node about
///   once, not once per change.
/// - **Isolated**: [`Batch::get`] sees the staged changes, and nothing else does until the commit.
///
/// The batch's `seq`s follow the core's length when its first change was staged. If anything
/// else appends to the core before the commit, the next change or the commit fails with
/// [`HyperbeeError::CoreChangedWhileStaging`] and the batch's changes should be discarded.
#[derive(Debug)]
pub struct Batch {
    /// A tree on the same core, with its own block cache and staged blocks.
    tree: Tree,
}

impl Batch {
    pub(crate) fn new(tree: Tree) -> Self {
        Self { tree }
    }

    /// The number of blocks, counting staged ones: the `seq` of the next change.
    pub fn version(&self) -> u64 {
        self.tree.version()
    }

    /// Get the value for `key`, counting staged changes. Like [`Hyperbee::get`](crate::Hyperbee::get).
    pub async fn get(&self, key: &[u8]) -> Result<Option<(u64, Option<Vec<u8>>)>, HyperbeeError> {
        self.tree.get(key).await
    }

    /// Stage putting `key` and `value`. Like [`Hyperbee::put`](crate::Hyperbee::put): returns
    /// the `seq` of the old key if it was replaced, and the `seq` the new one will have.
    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "`&mut` keeps two changes from being staged at once, which would give both the same `seq`"
    )]
    pub async fn put(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<(Option<u64>, u64), HyperbeeError> {
        self.tree.put(key, value).await
    }

    /// Stage deleting `key`. Like [`Hyperbee::del`](crate::Hyperbee::del): returns the `seq` of
    /// the key if it was there.
    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "`&mut` keeps two changes from being staged at once, which would give both the same `seq`"
    )]
    pub async fn del(&mut self, key: &[u8]) -> Result<Option<u64>, HyperbeeError> {
        self.tree.del(key).await
    }

    /// Append every staged change to the core in one append. Nothing is appended if no change
    /// was staged.
    /// # Errors
    /// when something else appended to the core since the first change was staged, or the
    /// append fails
    pub async fn commit(self) -> Result<(), HyperbeeError> {
        self.tree.append_staged().await
    }
}

#[cfg(test)]
mod test {
    use super::Batch;
    use crate::{
        test::{check_tree, i32_key_vec, Rand},
        HyperbeeError, Tree,
    };

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn shuffled_keys(count: i32) -> Vec<Vec<u8>> {
        Rand::default().shuffle((0..count).map(i32_key_vec).collect())
    }

    /// Every key maps to itself, read through a tree with an empty cache, so from the core.
    async fn assert_reopened_tree_has(tree: &Tree, keys: &[Vec<u8>]) -> TestResult {
        let reopened = Tree::from_hypercore(tree.core().clone())?;
        check_tree(&reopened).await?;
        for key in keys {
            assert_eq!(reopened.get(key).await?.unwrap().1, Some(key.clone()));
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_batch_appends_every_change_at_once() -> TestResult {
        let tree = Tree::from_ram().await?;
        let keys = shuffled_keys(100);
        let mut batch = Batch::new(tree.batch());
        for (index, key) in keys.iter().enumerate() {
            let (replaced, seq) = batch.put(key, Some(key)).await?;
            assert_eq!(replaced, None);
            // The header, then one block per change.
            assert_eq!(seq, 1 + index as u64);
        }
        assert_eq!(
            tree.core().info().length,
            1,
            "only the header before the commit"
        );
        batch.commit().await?;

        assert_eq!(tree.version(), 101);
        assert_reopened_tree_has(&tree, &keys).await?;

        // A put after the batch builds on the tree it left.
        let after = i32_key_vec(100);
        tree.put(&after, Some(&after)).await?;
        assert_reopened_tree_has(&tree, &[keys, vec![after]].concat()).await
    }

    #[tokio::test]
    async fn staged_changes_are_seen_by_the_batch_only() -> TestResult {
        let tree = Tree::from_ram().await?;
        tree.put(b"old", Some(b"1")).await?;
        let mut batch = Batch::new(tree.batch());
        batch.put(b"new", Some(b"2")).await?;
        batch.put(b"old", Some(b"3")).await?;

        assert_eq!(batch.get(b"new").await?, Some((2, Some(b"2".to_vec()))));
        assert_eq!(batch.get(b"old").await?, Some((3, Some(b"3".to_vec()))));
        assert_eq!(tree.get(b"new").await?, None);
        assert_eq!(tree.get(b"old").await?, Some((1, Some(b"1".to_vec()))));

        batch.commit().await?;
        assert_eq!(tree.get(b"new").await?, Some((2, Some(b"2".to_vec()))));
        assert_eq!(tree.get(b"old").await?, Some((3, Some(b"3".to_vec()))));
        Ok(())
    }

    #[tokio::test]
    async fn a_dropped_batch_writes_nothing() -> TestResult {
        let tree = Tree::from_ram().await?;
        let keys = shuffled_keys(50);
        for key in &keys {
            tree.put(key, Some(key)).await?;
        }
        let length = tree.core().info().length;
        {
            let mut batch = Batch::new(tree.batch());
            for key in shuffled_keys(100) {
                batch.put(&key, Some(b"discarded")).await?;
            }
        }
        assert_eq!(tree.core().info().length, length);
        // The tree's own cached nodes were not changed by the batch.
        check_tree(&tree).await?;
        for key in &keys {
            assert_eq!(tree.get(key).await?.unwrap().1, Some(key.clone()));
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_batch_writes_each_changed_node_about_once() -> TestResult {
        let keys = shuffled_keys(1000);
        let one_put_at_a_time = Tree::from_ram().await?;
        for key in &keys {
            one_put_at_a_time.put(key, Some(key)).await?;
        }
        let batched = Tree::from_ram().await?;
        let mut batch = Batch::new(batched.batch());
        for key in &keys {
            batch.put(key, Some(key)).await?;
        }
        batch.commit().await?;

        let unbatched_bytes = one_put_at_a_time.core().info().byte_length;
        let batched_bytes = batched.core().info().byte_length;
        assert_eq!(
            batched.core().info().length,
            one_put_at_a_time.core().info().length
        );
        assert!(
            batched_bytes * 3 < unbatched_bytes,
            "batched {batched_bytes} bytes, one put at a time {unbatched_bytes}"
        );
        assert_reopened_tree_has(&batched, &keys).await
    }

    #[tokio::test]
    async fn a_batch_on_an_existing_tree_puts_replaces_and_deletes() -> TestResult {
        let tree = Tree::from_ram().await?;
        let keys = shuffled_keys(200);
        let (kept, changed) = keys.split_at(100);
        for key in kept {
            tree.put(key, Some(key)).await?;
        }
        let mut batch = Batch::new(tree.batch());
        for key in changed {
            batch.put(key, Some(b"replaced later")).await?;
        }
        for key in changed {
            batch.put(key, Some(key)).await?;
        }
        let (deleted, kept) = kept.split_at(30);
        for key in deleted {
            assert!(batch.del(key).await?.is_some());
        }
        batch.commit().await?;

        let reopened = Tree::from_hypercore(tree.core().clone())?;
        for key in deleted {
            assert_eq!(reopened.get(key).await?, None);
        }
        assert_reopened_tree_has(&tree, kept).await?;
        assert_reopened_tree_has(&tree, changed).await
    }

    #[tokio::test]
    async fn an_append_from_outside_the_batch_fails_it() -> TestResult {
        let tree = Tree::from_ram().await?;
        tree.put(b"a", None).await?;
        let mut batch = Batch::new(tree.batch());
        batch.put(b"b", None).await?;
        tree.put(b"c", None).await?;

        let error = batch.put(b"d", None).await.unwrap_err();
        assert!(matches!(
            error,
            HyperbeeError::CoreChangedWhileStaging {
                expected_length: 2,
                actual_length: 3
            }
        ));
        let error = batch.commit().await.unwrap_err();
        assert!(matches!(
            error,
            HyperbeeError::CoreChangedWhileStaging { .. }
        ));
        assert_eq!(tree.core().info().length, 3);
        Ok(())
    }

    #[tokio::test]
    async fn an_empty_batch_writes_nothing() -> TestResult {
        let tree = Tree::from_ram().await?;
        Batch::new(tree.batch()).commit().await?;
        assert_eq!(tree.core().info().length, 0);
        Ok(())
    }
}
