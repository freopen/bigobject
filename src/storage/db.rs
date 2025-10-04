use std::{
    any::Any,
    cell::RefCell,
    collections::BTreeSet,
    marker::PhantomData,
    path::Path,
    pin::Pin,
    sync::{atomic::Ordering, Arc},
};

use parking_lot::{Mutex, RwLock};

use crate::{
    storage::{
        guard::{RGuard, WGuard},
        tls::{EPOCH_LOWER, EPOCH_UPPER},
    },
    BigObject,
};

#[derive(Clone)]
pub struct CacheEntry {
    pub weight: u64,
    pub data: Arc<dyn Any + Send + Sync>,
}

#[derive(Clone)]
struct Weighter;

impl quick_cache::Weighter<Vec<u8>, CacheEntry> for Weighter {
    fn weight(&self, _key: &Vec<u8>, value: &CacheEntry) -> u64 {
        value.weight
    }
}

#[derive(Clone, Default)]
struct ActiveLocks(Arc<Mutex<BTreeSet<u64>>>);

impl ActiveLocks {
    fn lock(&self) -> u64 {
        let id = EPOCH_UPPER.fetch_add(1, Ordering::Release) + 1;
        self.0.lock().insert(id);
        id
    }
    fn unlock(&self, id: u64) {
        let mut lock = self.0.lock();
        lock.remove(&id);
        EPOCH_LOWER.store(
            lock.first()
                .cloned()
                .unwrap_or_else(|| EPOCH_UPPER.load(Ordering::Acquire)),
            Ordering::SeqCst,
        );
    }
}

#[derive(Debug)]
pub(crate) struct DbInner {
    pub lock: RwLock<()>,
    pub cache: quick_cache::sync::Cache<Vec<u8>, CacheEntry, Weighter>,
    pub rocksdb: rocksdb::DB,
}

#[derive(Clone, Debug)]
pub struct Db<T: BigObject + Default>(Pin<Arc<DbInner>>, PhantomData<T>);

fn db_opts() -> rocksdb::Options {
    let mut opts = rocksdb::Options::default();
    opts.increase_parallelism(
        std::thread::available_parallelism()
            .unwrap_or_else(|_| std::num::NonZeroUsize::new(1).unwrap())
            .get() as i32,
    );
    opts.create_if_missing(true);
    opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
    opts.set_bottommost_compression_type(rocksdb::DBCompressionType::Zstd);
    opts.set_bottommost_compression_options(0, 5, 0, 16 * 1024, true);
    opts.set_bottommost_zstd_max_train_bytes(100 * 16 * 1024, true);
    opts.set_optimize_filters_for_hits(true);
    opts.set_bytes_per_sync(1024 * 1024);
    opts.set_allow_concurrent_memtable_write(false);
    opts.set_inplace_update_support(true);
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_cache_index_and_filter_blocks(true);
    opts.set_block_based_table_factory(&block_opts);
    opts.set_use_adaptive_mutex(true);
    opts.set_memtable_prefix_bloom_ratio(0.1);
    opts.set_memtable_whole_key_filtering(true);
    opts.set_max_log_file_size(1024 * 1024);
    opts.set_recycle_log_file_num(5);
    opts
}

impl<T: BigObject + Default> Db<T> {
    pub fn open<P: AsRef<Path>>(path: P) -> Self {
        let rocksdb = rocksdb::DB::open(&db_opts(), path).unwrap();
        Self(Arc::new(RwLock::new(DbInner { rocksdb })), PhantomData)
    }
    pub fn r(&self) -> RGuard<'_, T> {
        RGuard::new(self)
    }
    pub fn w(&self) -> WGuard<'_, T> {
        WGuard::new(self)
    }
}
