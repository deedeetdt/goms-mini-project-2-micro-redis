use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};

use bytes::Bytes;

pub const DATABASE_COUNT: usize = 16;

// Strings and lists share a keyspace, so a key cannot hold both at once.
enum Value {
    String(Bytes),
    List(VecDeque<Bytes>),
}

#[derive(Clone, Copy)]
pub enum Side {
    Left,
    Right,
}

impl Side {
    fn push(self, list: &mut VecDeque<Bytes>, value: Bytes) {
        match self {
            Self::Left => list.push_front(value),
            Self::Right => list.push_back(value),
        }
    }
}

#[derive(Debug)]
pub struct WrongType;

#[derive(Default)]
struct Database {
    entries: HashMap<Bytes, Value>,
}

pub struct Store {
    databases: [Mutex<Database>; DATABASE_COUNT],
}

impl Default for Store {
    fn default() -> Self {
        Self {
            databases: std::array::from_fn(|_| Mutex::new(Database::default())),
        }
    }
}

impl Store {
    // All methods holding a database lock are synchronous. Network I/O and
    // waiting for a pop happen only after these methods return.
    pub fn set(&self, database: usize, key: Vec<u8>, value: Bytes) {
        let previous = {
            let mut db = self.databases[database]
                .lock()
                .expect("database lock poisoned");
            db.entries.insert(Bytes::from(key), Value::String(value))
        };
        drop(previous);
    }

    pub fn get(&self, database: usize, key: &[u8]) -> Result<Option<Bytes>, WrongType> {
        let db = self.databases[database]
            .lock()
            .expect("database lock poisoned");
        match db.entries.get(key) {
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(Value::List(_)) => Err(WrongType),
            None => Ok(None),
        }
    }

    pub fn exists(&self, database: usize, keys: &[Vec<u8>]) -> i64 {
        let db = self.databases[database]
            .lock()
            .expect("database lock poisoned");
        let mut count = 0;
        for key in keys {
            if db.entries.contains_key(key.as_slice()) {
                count += 1;
            }
        }
        count
    }

    pub fn push(
        &self,
        database: usize,
        key: Bytes,
        values: Vec<Bytes>,
        side: Side,
    ) -> Result<usize, WrongType> {
        let mut db = self.databases[database]
            .lock()
            .expect("database lock poisoned");
        let entry = db
            .entries
            .entry(key)
            .or_insert_with(|| Value::List(VecDeque::new()));
        let Value::List(list) = entry else {
            return Err(WrongType);
        };
        for value in values {
            side.push(list, value);
        }
        Ok(list.len())
    }
}

#[cfg(test)]
mod tests;
