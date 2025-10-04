use std::{borrow::Borrow, collections::BTreeMap, io::Write, marker::PhantomData, ops::Index};

use lexord::{LexOrd, LexOrdSer};
use parking_lot::{ArcRwLockReadGuard, RawRwLock};

use crate::{
    bigobject::bigmap::basic::KeyRef,
    storage::{db::DbInner, guard::LOCK_CONTEXT},
};

#[derive(Default, Debug)]
pub struct Prefix<K: LexOrd, V> {
    db: Option<ArcRwLockReadGuard<RawRwLock, DbInner>>,
    prefix: Vec<u8>,
    id: u32,
    record_key_len: usize,
    entries: BTreeMap<Vec<u8>, V>,
    _phantom: PhantomData<K>,
}

impl<K, Q: ?Sized, V> Index<&Q> for Prefix<K, V>
where
    K: Borrow<Q> + LexOrd,
    Q: LexOrdSer,
{
    type Output = V;

    fn index(&self, index: &Q) -> &V {
        let mut ser_index = self.prefix.clone();
        index.to_write(&mut ser_index).unwrap();
        if let Some(value) = self.entries.get(&ser_index[self.prefix.len()..]) {
            value
        } else {
            
        }
    }
}
