//! Waiting for a range of keys to change.

use std::{pin::pin, sync::Arc};

use futures_lite::{Stream, StreamExt};

use crate::{
    blocks::Blocks,
    diff::{diff, KeyRange},
    error::HyperbeeError,
};

/// Two versions between which something being watched changed, from
/// [`Hyperbee::watch`](crate::Hyperbee::watch).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionChange {
    /// The last version looked at before, which is the `version_before` to give to
    /// [`Hyperbee::diff`](crate::Hyperbee::diff).
    pub before: u64,
    /// The version it was found to have changed by.
    pub after: u64,
}

/// Stream the versions at which a key in `range` was found to have changed, from now on. Mirrors
/// JS's `Watcher` in `index.js`.
/// # Errors
/// when `blocks` is a checkout, which never changes
pub(crate) fn watch(
    blocks: Arc<Blocks>,
    range: KeyRange,
) -> Result<impl Stream<Item = Result<VersionChange, HyperbeeError>> + Send, HyperbeeError> {
    if blocks.is_checkout() {
        return Err(HyperbeeError::CannotWatchCheckout);
    }
    // Subscribed before any look at the length, so growth after that look is never missed.
    let core_events = blocks.core().event_subscribe();
    let version = blocks.length();
    Ok(futures_lite::stream::try_unfold(
        (blocks, range, core_events, version),
        |(blocks, range, mut core_events, mut before)| async move {
            loop {
                let after = blocks.length();
                if after > before {
                    let mut differences = pin!(diff(blocks.clone(), before, after, range.clone()));
                    let first_difference = differences.next().await.transpose()?;
                    if first_difference.is_some() {
                        let change = VersionChange { before, after };
                        return Ok(Some((change, (blocks, range, core_events, after))));
                    }
                    before = after;
                } else if core_events.next().await.is_none() {
                    // Which event does not matter, and some are dropped when there are many: each
                    // is only a reason to look at the length again.
                    return Ok(None);
                }
            }
        },
    ))
}

#[cfg(test)]
mod test {
    use std::{ops::Bound, time::Duration};

    use futures_lite::future::poll_once;

    use super::*;
    use crate::tree::Tree;

    fn watch_b_to_d(
        tree: &Tree,
    ) -> Result<impl Stream<Item = Result<VersionChange, HyperbeeError>> + Send, HyperbeeError>
    {
        let range = (
            Bound::Included(b"b".to_vec()),
            Bound::Excluded(b"d".to_vec()),
        );
        watch(tree.blocks.clone(), range)
    }

    #[tokio::test]
    async fn yields_only_when_the_range_changed() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        tree.put(b"b", None).await?;
        let mut changes = pin!(watch_b_to_d(&tree)?);
        assert!(poll_once(changes.next()).await.is_none());

        // Before the stream is polled, and all at once.
        let before = tree.version();
        tree.put(b"b", None).await?;
        tree.put(b"c", None).await?;
        let after = tree.version();
        let change = changes.next().await.transpose()?;
        assert_eq!(change, Some(VersionChange { before, after }));

        // Outside the range, or undone before it is looked at.
        tree.put(b"a", None).await?;
        tree.put(b"d", None).await?;
        tree.put(b"cc", None).await?;
        tree.del(b"cc").await?;
        assert!(poll_once(changes.next()).await.is_none());

        let before = tree.version();
        tree.del(b"c").await?;
        let after = tree.version();
        let change = changes.next().await.transpose()?;
        assert_eq!(change, Some(VersionChange { before, after }));
        Ok(())
    }

    #[tokio::test]
    async fn wakes_for_a_change_made_while_waiting() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        let mut changes = pin!(watch_b_to_d(&tree)?);
        let change_later = async {
            // More than the core keeps events for.
            for _ in 0..100 {
                tree.put(b"a", None).await?;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            tree.put(b"c", None).await
        };
        let (change, changed) = tokio::time::timeout(
            Duration::from_secs(5),
            futures::future::join(changes.next(), change_later),
        )
        .await
        .expect("the watcher should have been woken");
        changed?;
        assert_eq!(change.transpose()?.unwrap().after, tree.version());
        Ok(())
    }

    #[tokio::test]
    async fn a_checkout_cannot_be_watched() -> Result<(), HyperbeeError> {
        let tree = Tree::from_ram().await?;
        assert!(matches!(
            watch_b_to_d(&tree.checkout(1)),
            Err(HyperbeeError::CannotWatchCheckout)
        ));
        Ok(())
    }
}
