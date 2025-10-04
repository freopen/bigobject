use lexord::{LexOrd, LexOrdSer};

pub struct Namespace([u8; 8]);

impl Namespace {
    pub fn new(id: u64) -> Self {
        Self(id.to_be_bytes())
    }
    pub fn id(&self) -> u64 {
        u64::from_be_bytes(self.0)
    }
    pub fn key<K: LexOrdSer>(&self, id: &K) -> Key {
        let mut key = self.0.to_vec();
        id.to_write(&mut key);
        Key::new(key)
    }
}

pub(crate) struct Key(Vec<u8>);

impl Key {
    pub fn new(key: Vec<u8>) -> Self {
        Self(key)
    }
    pub fn parse<T: LexOrd>(&self) -> lexord::Result<T> {
        T::from_read(&mut &self.0[8..])
    }
}
