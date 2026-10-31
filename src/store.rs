use std::{collections::HashMap, sync::Mutex};

use bytes::Bytes;

pub const DATABASE_COUNT: usize = 16;

// Keys own their bytes. Values use Bytes so GET can cheaply retain a snapshot.
type Database = HashMap<Vec<u8>, Bytes>;

pub struct Store {
    databases: [Mutex<Database>; DATABASE_COUNT],
}

impl Default for Store {
    fn default() -> Self {
        Self {
            databases: std::array::from_fn(|_| Mutex::new(HashMap::new())),
        }
    }
}

impl Store {
    // These methods are synchronous: every lock is released before they return.
    // The connection does all encoding and async network writes afterward.
    pub fn set(&self, database: usize, key: Vec<u8>, value: Bytes) {
        let previous = {
            let mut entries = self.databases[database]
                .lock()
                .expect("database lock poisoned");
            entries.insert(key, value)
        };
        // Free a replaced value outside the lock, if no GET still retains it.
        drop(previous);
    }

    pub fn get(&self, database: usize, key: &[u8]) -> Option<Bytes> {
        let entries = self.databases[database]
            .lock()
            .expect("database lock poisoned");
        // Bytes::clone shares the immutable data; it does not copy the payload.
        entries.get(key).cloned()
    }

    pub fn exists(&self, database: usize, keys: &[Vec<u8>]) -> i64 {
        let entries = self.databases[database]
            .lock()
            .expect("database lock poisoned");
        let mut count = 0;
        // Hold one lock for the entire command, including repeated keys.
        for key in keys {
            if entries.contains_key(key.as_slice()) {
                count += 1;
            }
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{Arc, mpsc},
        thread,
        time::Duration,
    };

    #[test]
    fn retaining_a_get_value_preserves_it_across_overwrite() {
        let store = Store::default();
        store.set(0, b"key".to_vec(), Bytes::from_static(b"before"));
        let snapshot = store.get(0, b"key").unwrap();
        store.set(0, b"key".to_vec(), Bytes::from_static(b"after"));
        assert_eq!(snapshot.as_ref(), b"before");
        assert_eq!(store.get(0, b"key").unwrap().as_ref(), b"after");
    }

    #[test]
    fn holding_one_database_lock_leaves_other_databases_available() {
        let store = Arc::new(Store::default());
        let database_zero = store.databases[0].lock().unwrap();
        let other_store = Arc::clone(&store);
        let (finished, received) = mpsc::channel();
        let worker = thread::spawn(move || {
            other_store.set(1, b"key".to_vec(), Bytes::from_static(b"value"));
            finished.send(()).unwrap();
        });
        let result = received.recv_timeout(Duration::from_secs(3));
        // Release before joining, even if the check failed, to avoid hanging.
        drop(database_zero);
        worker.join().unwrap();
        result.expect("database 1 waited for database 0's lock");
    }
}
