use crate::{
    changes::Changes, get_child, get_key_value, keys::InfiniteKeys, min_keys, nearest_node,
    put::propagate_changes_up_tree, Child, HyperbeeError, KeyValue, KeyValueData, NodePath,
    SharedNode, Tree, MAX_KEYS,
};

use tracing::info;
use Side::{Left, Right};

/// When deleting from a B-Tree, we might need to [`Side::merge`] or [`Side::rotate`] to
/// maintain the invariants of the tree. These have a "side" or handedness depending on which
/// way we rotate/merge. The methods on this impl help simplify that.
/// The left side is smaller than the right side
#[derive(Debug)]
enum Side {
    /// Toward smaller values
    Left,
    /// Toward bigger values.
    Right,
}
// TODO consider some trait on  node/children/keys to make the playing with entries easier

/// Glossary
/// father - parent node with a deficient child
/// deficient_index - index in the father of the deficient child
/// donor - the child of the father that donates to the deficint child
impl Side {
    /// After removing a key from an internal node (`node` where the key was at `key_index`), this
    /// functions replaces the removed key with a key from a child. It chooses the key by looking
    /// at the right an left children, descending to their leftmost/rightmost child, and selecting
    /// the one with the most keys. If they have the same number of keys, choose the left one.
    ///
    /// This mimics the behavior of JS HB.
    /// https://github.com/holepunchto/hyperbee/blob/e1b398f5afef707b73e62f575f2b166bcef1fa34/index.js#L1316-L1329
    async fn replace_removed_internal_key_with_a_key_from_leaf(
        path: &mut NodePath,
        node: SharedNode,
        key_index: usize,
    ) -> Result<(), HyperbeeError> {
        let left_child_index = key_index;
        let right_child_index = left_child_index + 1;

        let left_child = get_child(&node, left_child_index).await?;
        let (_, left_path) = nearest_node(left_child, &InfiniteKeys::Positive).await?;
        let num_left_keys = left_path.last().unwrap().0.read().unwrap().keys.len();

        let right_child = get_child(&node, right_child_index).await?;
        let (_, right_path) = nearest_node(right_child, &InfiniteKeys::Negative).await?;
        let num_right_keys = right_path.last().unwrap().0.read().unwrap().keys.len();

        let (child_index, replacement_key, mut path_to_bottom) = if num_left_keys < num_right_keys {
            let donor = right_path.last().unwrap().0.write().unwrap().keys.remove(0);
            (right_child_index, donor, right_path)
        } else {
            let donor = left_path
                .last()
                .unwrap()
                .0
                .write()
                .unwrap()
                .keys
                .pop()
                .unwrap();
            (left_child_index, donor, left_path)
        };
        node.write()
            .unwrap()
            .keys
            .insert(key_index, replacement_key);

        path.push((node.clone(), child_index));
        path.append(&mut path_to_bottom);
        Ok(())
    }

    /// This is just:
    /// match self { Right => index + 1, Left => index - 1 }
    /// but with bounds checking
    fn get_donor_index(&self, father: &SharedNode, deficient_index: usize) -> Option<usize> {
        match *self {
            Left => match deficient_index == 0 {
                true => None,
                false => Some(deficient_index - 1),
            },
            Right => match deficient_index + 1 >= father.read().unwrap().n_children() {
                true => None,
                false => Some(deficient_index + 1),
            },
        }
    }

    /// In both rotation and merge we need a key from the father
    fn get_key_index(&self, deficient_index: usize) -> usize {
        match self {
            Right => deficient_index,
            Left => deficient_index - 1,
        }
    }

    fn get_donor_key(&self, donor: &SharedNode) -> KeyValue {
        match self {
            Right => donor.write().unwrap().keys.remove(0),
            Left => donor
                .write()
                .unwrap()
                .keys
                .pop()
                .expect("keys should not be empty"),
        }
    }

    fn get_donor_child(&self, donor: &SharedNode) -> Option<Child> {
        if donor.read().unwrap().is_leaf() {
            return None;
        }
        Some(match self {
            Right => donor.write().unwrap().children.remove(0),
            Left => donor
                .write()
                .unwrap()
                .children
                .pop()
                .expect("node is not a leaf"),
        })
    }

    fn swap_donor_key_in_father(
        &self,
        father: &SharedNode,
        deficient_index: usize,
        key: KeyValue,
    ) -> KeyValue {
        let key_index = self.get_key_index(deficient_index);
        father
            .write()
            .unwrap()
            .keys
            .splice(key_index..=key_index, vec![key])
            .collect::<Vec<KeyValue>>()
            .pop()
            .expect("one val removed in splice")
    }

    fn insert_donations_into_deficient_child(
        &self,
        deficient_child: &SharedNode,
        key: KeyValue,
        child: Option<Child>,
    ) {
        match self {
            Right => {
                deficient_child.write().unwrap().keys.push(key);
                if let Some(child) = child {
                    deficient_child.write().unwrap().children.push(child);
                }
            }
            Left => {
                deficient_child.write().unwrap().keys.insert(0, key);
                if let Some(child) = child {
                    deficient_child.write().unwrap().children.insert(0, child);
                }
            }
        }
    }

    async fn can_rotate(
        &self,
        father: SharedNode,
        deficient_index: usize,
        order: usize,
    ) -> Result<Option<(usize, SharedNode)>, HyperbeeError> {
        let Some(donor_index) = self.get_donor_index(&father, deficient_index) else {
            return Ok(None);
        };
        let donor_child = get_child(&father, donor_index).await?;
        let can_rotate = min_keys(order) < donor_child.read().unwrap().keys.len();
        if can_rotate {
            Ok(Some((donor_index, donor_child)))
        } else {
            Ok(None)
        }
    }

    #[tracing::instrument(skip(self, father, changes))]
    async fn rotate(
        &self,
        father: SharedNode,
        deficient_index: usize,
        deficient_child: SharedNode,
        donor_index: usize,
        donor: SharedNode,
        changes: &mut Changes,
    ) -> Result<SharedNode, HyperbeeError> {
        // pull donated parts out of donor
        let donated_key = self.get_donor_key(&donor);
        let donated_child = self.get_donor_child(&donor);

        // swap donated_key in father to get key for deficient_child
        let donated_key_from_father =
            self.swap_donor_key_in_father(&father, deficient_index, donated_key);

        self.insert_donations_into_deficient_child(
            &deficient_child,
            donated_key_from_father,
            donated_child,
        );

        father.write().unwrap().children[donor_index] = changes.add_node(donor);
        father.write().unwrap().children[deficient_index] = changes.add_node(deficient_child);

        Ok(father)
    }

    async fn maybe_rotate(
        &self,
        father: SharedNode,
        deficient_index: usize,
        deficient_child: SharedNode,
        order: usize,
        changes: &mut Changes,
    ) -> Result<Option<SharedNode>, HyperbeeError> {
        let Some((donor_index, donor_child)) = self
            .can_rotate(father.clone(), deficient_index, order)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(
            self.rotate(
                father,
                deficient_index,
                deficient_child,
                donor_index,
                donor_child,
                changes,
            )
            .await?,
        ))
    }

    #[tracing::instrument(skip(self, father, changes))]
    async fn maybe_merge(
        &self,
        father: SharedNode,
        deficient_index: usize,
        deficient_child: SharedNode,
        changes: &mut Changes,
    ) -> Result<Option<SharedNode>, HyperbeeError> {
        let Some(donor_index) = self.get_donor_index(&father, deficient_index) else {
            return Ok(None);
        };

        // Order donor child and deficient child from lowest to highest.
        let (left, right) = {
            let donor_child = get_child(&father, donor_index).await?;
            match self {
                Right => (deficient_child, donor_child),
                Left => (donor_child, deficient_child),
            }
        };

        let key_index = self.get_key_index(deficient_index);
        let donated_key_from_father = father.write().unwrap().keys.remove(key_index);

        // remove RHS child from father
        let right_child_index = match self {
            Right => deficient_index + 1,
            Left => deficient_index,
        };
        father
            .write()
            .unwrap()
            .children
            .splice(right_child_index..=right_child_index, vec![]);

        // Move donated key from father, then RHS keys and children, into LHS.
        // `left` and `right` are distinct siblings, so holding both locks cannot self-deadlock.
        {
            let mut left = left.write().unwrap();
            let mut right = right.write().unwrap();
            left.keys.push(donated_key_from_father);
            left.keys.append(&mut right.keys);
            left.children.append(&mut right.children);
        }
        // Replace new LHS child in the father
        info!("add merged nodes father changes: {left:#?}");
        let left_ref = changes.add_node(left.clone());

        father
            .write()
            .unwrap()
            .children
            .splice((right_child_index - 1)..(right_child_index), vec![left_ref]);
        Ok(Some(father))
    }
}

#[tracing::instrument(skip(father, changes))]
/// The orering of the kinds of repairs here is choosen to match the Hyperbee-js implementation
/// Returns the updated father node with it's deficient child problem fixed.
/// However, the father node itself may now be in-need of repair.
async fn repair_one(
    father: SharedNode,
    deficient_index: usize,
    deficient_child: SharedNode,
    order: usize,
    changes: &mut Changes,
) -> Result<SharedNode, HyperbeeError> {
    // NB: We do the same as JavaScript Hyperbee which is:
    // 1 rotate from left
    // 2 rotate from right
    // 3 merge from left
    // 4 merge from right
    // See here: https://github.com/holepunchto/hyperbee/blob/e1b398f5afef707b73e62f575f2b166bcef1fa34/index.js#L1343-L1368
    if let Some(res) = Left
        .maybe_rotate(
            father.clone(),
            deficient_index,
            deficient_child.clone(),
            order,
            changes,
        )
        .await?
    {
        info!("rotated from left");
        return Ok(res);
    }
    if let Some(res) = Right
        .maybe_rotate(
            father.clone(),
            deficient_index,
            deficient_child.clone(),
            order,
            changes,
        )
        .await?
    {
        info!("rotated from right");
        return Ok(res);
    }
    if let Some(res) = Left
        .maybe_merge(
            father.clone(),
            deficient_index,
            deficient_child.clone(),
            changes,
        )
        .await?
    {
        info!("merged from left");
        return Ok(res);
    }
    if let Some(res) = Right
        .maybe_merge(
            father.clone(),
            deficient_index,
            deficient_child.clone(),
            changes,
        )
        .await?
    {
        info!("merged from right");
        return Ok(res);
    }
    panic!("this should never happen");
}
/// Repair `deficient_child`, the child of the last node in `path`, then whichever of its ancestors
/// that leaves deficient.
#[tracing::instrument(skip(path, deficient_child, changes))]
async fn repair(
    path: &mut NodePath,
    mut deficient_child: SharedNode,
    order: usize,
    changes: &mut Changes,
) -> Result<Child, HyperbeeError> {
    let (mut father, mut deficient_index) =
        path.pop().expect("path.len() > 0 should be checked before");

    let father_ref = loop {
        let father_with_repaired_child =
            repair_one(father, deficient_index, deficient_child, order, changes).await?;

        // if repair above created an empty root, we are done.
        // It is not so obvious why this is true, so to explain:
        // only merges steal keys from the father, so the above was a merge
        // the last change commited was the newly merged node
        // so if we stop now, since this is the last commited change, it becomes the root
        if path.is_empty()
            && father_with_repaired_child.read().unwrap().keys.is_empty()
            && father_with_repaired_child.read().unwrap().n_children() == 1
        {
            // get the ref of the new root, which is the ref to child 0 in the father
            info!("\nrepair removed all keys from root. Replacing root with it's child");
            break father_with_repaired_child.read().unwrap().children[0].clone();
        }

        // if no more nodes, or father does not need repair, we are done
        if path.is_empty()
            || father_with_repaired_child.read().unwrap().keys.len() >= min_keys(order)
        {
            break changes.add_node(father_with_repaired_child);
        }

        // continue repairs
        deficient_child = father_with_repaired_child;
        (father, deficient_index) = path.pop().expect("path.is_empty() checked above");
    };

    Ok(father_ref)
}

fn cas_always_true(_kv: &KeyValueData) -> bool {
    true
}

impl Tree {
    pub async fn del_compare_and_swap(
        &self,
        key: &[u8],
        compare_and_swap: impl FnOnce(&KeyValueData) -> bool,
    ) -> Result<Option<(bool, u64)>, HyperbeeError> {
        let _writing = self.blocks.lock_for_writing().await?;
        let Some(root) = self.get_root(false).await? else {
            return Ok(None);
        };

        let (matched, mut path) = nearest_node(root.clone(), key).await?;

        let Some(seq) = matched else {
            return Ok(None);
        };

        // run user provided `cas` function
        {
            let len = path.len();
            let (node, index) = &path[len - 1];
            let kv = get_key_value(node, *index).await?;
            if !compare_and_swap(&kv) {
                return Ok(Some((false, seq)));
            }
        }
        // NB: js hyperbee stores the "key" the deleted "key" in the created BlockEntry. So we are
        // doing that too
        let mut changes: Changes = Changes::new(self.version(), key, None);

        let (cur_node, cur_index) = path
            .pop()
            .expect("nearest_node always returns at least one node");

        // remove the key from the node
        cur_node.write().unwrap().keys.remove(cur_index);

        if cur_node.read().unwrap().is_leaf() {
            info!("deleted key from leaf");
            path.push((cur_node.clone(), cur_index));
        } else {
            // removed from internal node
            info!("deleted key from internal node");
            Side::replace_removed_internal_key_with_a_key_from_leaf(&mut path, cur_node, cur_index)
                .await?;
        };

        let (bottom_node, _) = path.pop().expect("if/else above ensures path is not empty");
        // if node is not root and is deficient do repair. This repairs all deficient nodes in the
        // path
        let child_ref =
            if !path.is_empty() && bottom_node.read().unwrap().keys.len() < min_keys(MAX_KEYS) {
                info!("del requires a rebalance");
                repair(&mut path, bottom_node, MAX_KEYS, &mut changes).await?
            } else {
                info!("del does not require a rebalance");
                changes.add_node(bottom_node.clone())
            };

        // if not root propagate changes
        if !path.is_empty() {
            info!("propagating changes");
            propagate_changes_up_tree(&mut changes, path, child_ref);
        };

        self.blocks.add_changes(changes).await?;
        Ok(Some((true, seq)))
    }

    pub async fn del(&self, key: &[u8]) -> Result<Option<u64>, HyperbeeError> {
        let Some((deleted, seq)) = self.del_compare_and_swap(key, cas_always_true).await? else {
            return Ok(None);
        };
        if deleted {
            return Ok(Some(seq));
        }
        panic!("cas_always_true implies `deleted` always true");
    }
}

#[cfg(test)]
/// There are a few checks we (should) do for each unit test here
/// * Check the `del`'d element is actually gone with ~hb.get
/// * Run check_tree after del to make sure tree still has all invariants
/// * TODO Check expected final shape of the entire tree. Probably with hb.print() == expected
/// * TODO Compare structure with hyperbees-js (do this in integration tests
///
/// rough enumeration of possible test cases
///
/// key exists y/n
/// underflow y/n
/// deleted from: leaf, internal, root
/// how far up tree repairs are needed: once, some, all
/// kind of repair: rotate, merge
/// repair direction: left, right
///
/// Basic cases:
/// key does not exist.
/// key exists but no underflow with key in: root, internal, leaf
///
/// The rest of the cases multiply:
///
/// for x of (leaf, internal, root) do
///   for y of (once, some, all) do
///       for z of (rigt, left) do
///           for a of (merge, rotate) do
///               exists underflow x y z a
///
/// This gives 40 tests
/// This does account for different cascading combinations of repair up the tree.
///
mod test {
    use crate::{
        test::{check_tree, i32_key_vec, Rand},
        Hyperbee, Tree,
    };

    #[tokio::test]
    async fn empty_tree_no_key() -> Result<(), Box<dyn std::error::Error>> {
        let hb = Tree::from_ram().await?;
        let key = vec![1];
        let res = hb.del(&key).await?;
        assert!(res.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn no_key() -> Result<(), Box<dyn std::error::Error>> {
        let (hb, ..) = crate::test::hb_put!(0..10).await?;
        let key = vec![1];
        let res = hb.del(&key).await?;
        assert!(res.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn delete_from_root_that_is_leaf() -> Result<(), Box<dyn std::error::Error>> {
        let (hb, keys) = crate::test::hb_put!(0..4).await?;
        let k = &keys[0].clone();
        let res = hb.del(k).await?;
        assert!(res.is_some());

        let res = hb.get(k).await?;
        assert_eq!(res, None);

        let res = hb.get(&keys[1].clone()).await?;
        assert!(res.is_some());
        check_tree(&hb).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_from_leaf_no_underflow() -> Result<(), Box<dyn std::error::Error>> {
        let (hb, keys) = crate::test::hb_put!(0..10).await?;
        let k = &keys.last().unwrap().clone();
        let res = hb.del(k).await?;
        assert!(res.is_some());
        let res = hb.get(k).await?;
        assert_eq!(res, None);
        check_tree(&hb).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_last_key() -> Result<(), Box<dyn std::error::Error>> {
        let (hb, keys) = crate::test::hb_put!(0..1).await?;
        let k = &keys.last().unwrap().clone();
        let res = hb.del(k).await?;
        assert!(res.is_some());
        let res = hb.get(k).await?;
        assert_eq!(res, None);
        check_tree(&hb).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_from_leaf_with_underflow_rotate_left() -> Result<(), Box<dyn std::error::Error>>
    {
        let (hb, keys) = crate::test::hb_put!(0..6).await?;
        let k = keys[0].clone();
        let res = hb.del(&k).await?;
        assert!(res.is_some());
        let res = hb.get(&k).await?;
        assert_eq!(res, None);
        check_tree(&hb).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_from_leaf_with_underflow_rotate_right() -> Result<(), Box<dyn std::error::Error>>
    {
        let (hb, keys) = crate::test::hb_put!(&[1, 2, 3, 4, 5, 0]).await?;
        let k = keys[keys.len() - 2].clone();
        let res = hb.del(&k).await?;
        assert!(res.is_some());
        let res = hb.get(&k).await?;
        assert_eq!(res, None);
        check_tree(&hb).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_from_leaf_with_underflow_merge_left() -> Result<(), Box<dyn std::error::Error>>
    {
        let (hb, keys) = crate::test::hb_put!(0..5).await?;
        let k = keys[0].clone();
        let res = hb.del(&k).await?;
        assert!(res.is_some());
        let res = hb.get(&k).await?;
        assert_eq!(res, None);
        check_tree(&hb).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_from_internal_no_underflow() -> Result<(), Box<dyn std::error::Error>> {
        let (hb, keys) = crate::test::hb_put!(0..19).await?;
        let k = keys[5].clone();
        let res = hb.del(&k).await?;
        assert!(res.is_some());
        let res = hb.get(&k).await?;
        assert_eq!(res, None);
        check_tree(&hb).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_from_internal_node_with_underflow_merge(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (hb, keys) = crate::test::hb_put!(0..19).await?;
        let k = keys[10].clone();
        let res = hb.del(&k).await?;
        assert!(res.is_some());
        let res = hb.get(&k).await?;
        assert_eq!(res, None);
        check_tree(&hb).await?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_from_internal_node_with_underflow_rotate(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (hb, keys) = crate::test::hb_put!(0..25).await?;
        let k = keys[10].clone();
        let res = hb.del(&k).await?;
        assert!(res.is_some());
        let res = hb.get(&k).await?;
        assert_eq!(res, None);
        check_tree(&hb).await?;
        Ok(())
    }

    #[tokio::test]
    async fn bug_where_root_was_not_getting_replaced() -> Result<(), Box<dyn std::error::Error>> {
        let (hb, keys) = crate::test::hb_put!(0..5).await?;
        for k in keys.iter() {
            hb.del(k).await?;
            let res = hb.get(k).await?;
            assert_eq!(res, None);
            check_tree(&hb).await?;
        }
        Ok(())
    }

    /// Instead of enumerating all possible cases we try a bunch of random cases, which checking
    /// for deletion and that the tree maintains all invariants.
    #[tokio::test]
    async fn rand_delete() -> Result<(), Box<dyn std::error::Error>> {
        let rand = Rand::default();
        let hb = Tree::from_ram().await?;

        let keys: Vec<Vec<u8>> = (0..100).map(i32_key_vec).collect();
        let keys = rand.shuffle(keys);

        for k in keys.iter() {
            let val: Option<&[u8]> = Some(k);
            hb.put(k, val).await?;
        }

        for k in rand.shuffle(keys).iter() {
            hb.del(k).await?;
            let res = hb.get(k).await?;
            assert_eq!(res, None);
            check_tree(&hb).await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_del_compare_and_swap() -> Result<(), Box<dyn std::error::Error>> {
        let hb = Hyperbee::from_ram().await?;
        let k = b"foo";

        let res = hb.del_compare_and_swap(k, |_old| false).await?;
        assert_eq!(res, None);

        let _ = hb.put(k, None).await?;

        let res = hb.del_compare_and_swap(b"no_key", |_| false).await?;
        assert_eq!(res, None);
        let res = hb.del_compare_and_swap(b"no_key", |_| true).await?;
        assert_eq!(res, None);

        let res = hb.del_compare_and_swap(k, |_old| false).await?;
        assert_eq!(res, Some((false, 1)));

        assert!(hb.get(k).await?.is_some());

        let res = hb.del_compare_and_swap(k, |_old| true).await?;
        assert_eq!(res, Some((true, 1)));
        assert!(hb.get(k).await?.is_none());
        Ok(())
    }
}
