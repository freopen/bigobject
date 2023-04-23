pub mod basic;
pub mod bigobject;
pub mod iter;

use std::collections::BTreeMap;

use serde::{de::DeserializeOwned, Serialize};

use crate::{
    bigobject::BigObject,
    storage::{guard::PhantomContext, prefix::Prefix},
};

pub trait Key: Serialize + DeserializeOwned + Ord + Clone + 'static {}
impl<T: Serialize + DeserializeOwned + Ord + Clone + 'static> Key for T {}

pub struct BigMap<K: Key, V: BigObject> {
    prefix: Option<Prefix>,
    changes: BTreeMap<K, Option<V>>,
    _phantom: PhantomContext,
}
