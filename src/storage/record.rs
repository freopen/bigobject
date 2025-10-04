use std::{
    any::Any,
    ptr::NonNull,
    sync::atomic::{AtomicU64, Ordering},
};

use crate::{storage::tls::EPOCH_UPPER, BigObject};

pub struct Record<T: BigObject> {
    data: T,
    subprefixes: Vec<u32>,
}

impl<T: BigObject> Record<T> {
    fn deserialize(ser: &[u8]) -> CacheEntryRef {
        let cache_entry = CacheEntry {
            size: ser.len() as u64,
            epoch: EPOCH_UPPER.load(Ordering::Acquire).into(),
            data: ser.to_vec(),
        };
        let cache_entry_ptr =
            Box::into_raw(Box::new(cache_entry) as Box<CacheEntry<dyn Any + Send + Sync>>);
        CacheEntryRef(NonNull::new(cache_entry_ptr).unwrap())
    }
}

pub struct CacheEntry<T: ?Sized> {
    pub size: u64,
    pub epoch: AtomicU64,
    pub data: T,
}

pub struct CacheEntryRef(NonNull<CacheEntry<dyn Any + Send + Sync>>);

impl Clone for CacheEntryRef {
    fn clone(&self) -> Self {
        unsafe {
            self.0
                .as_ref()
                .epoch
                .fetch_max(EPOCH_UPPER.load(Ordering::Acquire), Ordering::Release);
        }
        Self(self.0)
    }
}

impl CacheEntryRef {
    unsafe fn full_drop(self) {
        Box::from_raw(self.0.as_ptr());
    }
}
