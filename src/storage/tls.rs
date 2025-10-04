use std::{cell::RefCell, sync::atomic::AtomicU64};

use crate::storage::db::DbInner;

pub static EPOCH_LOWER: AtomicU64 = AtomicU64::new(0);
pub static EPOCH_UPPER: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
pub struct Tls {
    pub db: Option<&'static DbInner>,
}

thread_local! {
    pub static TLS: RefCell<Tls> = RefCell::default();
}
