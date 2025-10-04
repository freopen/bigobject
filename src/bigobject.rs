use std::any::Any;

use serde::{de::DeserializeOwned, Serialize};

pub mod bigmap;
pub mod bigvec;

pub trait BigObject: Any + Serialize + DeserializeOwned + Send + Sync {}
impl<T: Any + Serialize + DeserializeOwned + Send + Sync> BigObject for T {}
