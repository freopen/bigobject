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

impl<K, V> BigObject for BigMap<K, V>
where
    Self: Serialize + DeserializeOwned + Any,
    K: Key,
    V: BigObject,
{
    fn initialize<'a, F: FnOnce() -> &'a mut Prefix>(&mut self, prefix: F) {
        self.prefix = Some(prefix().clone());
    }

    fn finalize<'a, F: FnOnce() -> &'a mut Prefix>(&mut self, prefix: F, batch: &mut Batch) {
        let prefix = self.prefix.get_or_insert_with(|| {
            let prefix = prefix().clone();
            batch.delete_prefix(&prefix);
            prefix
        });
        for (key, value) in take(&mut self.changes).into_iter() {
            if let Some(value) = value {
                batch.put(prefix, &key, value);
            } else {
                batch.delete(prefix, &key);
            }
        }
    }
    fn big_clone(&self) -> Self {
        assert!(self.changes.is_empty());
        Self {
            prefix: self.prefix.as_ref().map(|prefix| prefix.clone()),
            changes: BTreeMap::new(),
            _phantom: Default::default(),
        }
    }
}
