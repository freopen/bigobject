use std::{
    borrow::Borrow,
    collections::BTreeMap,
    ops::{Index, IndexMut},
    sync::Arc,
};

use serde::Serialize;

use crate::{
    bigobject::{bigmap::Key, BigObject},
    storage::{
        db::{CacheEntry, SyncWrapper},
        guard::LOCK_CONTEXT,
        prefix::Prefix,
    },
    BigMap,
};

pub trait KeyRef: Serialize + Ord {}
impl<T: Serialize + Ord + ?Sized> KeyRef for T {}

fn lock_context_get<T: BigObject, K: KeyRef>(prefix: &Prefix, key: &K) -> Option<&'static T> {
    LOCK_CONTEXT.with(|context| {
        let context = context.borrow_mut().unwrap();
        let mut key_prefix = prefix.clone();
        let prefix_len = key_prefix.append_map_key(key);
        let db_key = key_prefix.into_leaf(prefix_len);
        context
            .db
            .cache
            .get_with_by_ref(&db_key, || {
                if let Some(encoded) = context.db.rocksdb.get_pinned(&db_key).unwrap() {
                    let mut value = rmp_serde::decode::from_slice::<T>(&encoded).unwrap();
                    let mut key_prefix = Prefix::from_leaf(db_key.clone(), prefix_len);
                    value.initialize(|| &mut key_prefix);
                    CacheEntry {
                        len: (key_prefix.len() + encoded.len()).try_into().unwrap(),
                        value: Some(Arc::new(SyncWrapper(value))),
                    }
                } else {
                    CacheEntry {
                        len: db_key.len().try_into().unwrap(),
                        value: None,
                    }
                }
            })
            .value
            .map(|value| {
                &context
                    .read_stash
                    .push_get(value)
                    .downcast_ref::<SyncWrapper<T>>()
                    .unwrap()
                    .0
            })
    })
}

impl<K: Key, V: BigObject> Default for BigMap<K, V> {
    fn default() -> Self {
        Self {
            prefix: None,
            changes: BTreeMap::new(),
            _phantom: Default::default(),
        }
    }
}

impl<K, Q, V> Index<&Q> for BigMap<K, V>
where
    K: Borrow<Q> + Key,
    Q: KeyRef + ?Sized,
    V: BigObject,
{
    type Output = V;

    fn index(&self, key: &Q) -> &V {
        self.get(key).unwrap()
    }
}

impl<K, Q, V> IndexMut<&Q> for BigMap<K, V>
where
    K: Borrow<Q> + Key,
    Q: KeyRef + ?Sized + ToOwned<Owned = K>,
    V: BigObject,
{
    fn index_mut(&mut self, key: &Q) -> &mut V {
        self.get_mut(key).unwrap()
    }
}

impl<K: Key, V: BigObject> BigMap<K, V> {
    pub fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: KeyRef + ?Sized,
    {
        self.changes.get(key).map_or_else(
            || {
                self.prefix
                    .as_ref()
                    .and_then(|prefix| lock_context_get(prefix, &key))
            },
            |value| value.as_ref(),
        )
    }
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: KeyRef + ?Sized + ToOwned<Owned = K>,
    {
        if !self.changes.contains_key(key) {
            self.changes.insert(
                key.to_owned(),
                self.prefix
                    .as_ref()
                    .and_then(|prefix| lock_context_get(prefix, &key).map(V::big_clone)),
            );
        }
        self.changes.get_mut(key).unwrap().as_mut()
    }
    pub fn insert(&mut self, key: K, value: V) {
        self.changes.insert(key, Some(value));
    }
    pub fn remove<Q>(&mut self, key: &Q)
    where
        K: Borrow<Q>,
        Q: KeyRef + ?Sized + ToOwned<Owned = K>,
    {
        match self.changes.get_mut(key) {
            Some(value) => {
                *value = None;
            }
            None => {
                self.changes.insert(key.to_owned(), None);
            }
        };
    }
    pub fn clear(&mut self) {
        self.prefix = None;
        self.changes = BTreeMap::new();
    }
}
