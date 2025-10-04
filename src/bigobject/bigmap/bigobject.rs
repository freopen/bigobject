use std::{any::Any, collections::BTreeMap, mem::take};

use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize, Serializer};

use crate::{
    bigobject::{bigmap::Key, BigObject},
    storage::{batch::Batch, prefix::Prefix},
    BigMap,
};

impl<K: Key, V: BigObject> Serialize for BigMap<K, V> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_unit()
    }
}

impl<'a, K: Key, V: BigObject> Deserialize<'a> for BigMap<K, V> {
    fn deserialize<D: Deserializer<'a>>(_deserializer: D) -> Result<Self, D::Error> {
        Ok(Self {
            prefix: None,
            changes: BTreeMap::new(),
            _phantom: Default::default(),
        })
    }
}
