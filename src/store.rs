use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use tokio::{sync::oneshot, time::Instant};

mod waiters;
use waiters::Waiters;

use crate::blocking::PendingPop;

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

    fn pop(self, list: &mut VecDeque<Bytes>) -> Option<Bytes> {
        match self {
            Self::Left => list.pop_front(),
            Self::Right => list.pop_back(),
        }
    }
}

#[derive(Debug)]
pub struct WrongType;

// Both immediate and delayed pops report which key supplied the item.
#[derive(Debug)]
pub struct Popped {
    pub key: Bytes,
    pub value: Bytes,
}

// A completed wait can deliver an item, time out, or report a type error.
pub type PopResult = Result<Option<Popped>, WrongType>;

pub enum PopAttempt {
    Ready(Popped),
    Waiting(PendingPop),
}

#[derive(Default)]
struct Database {
    entries: HashMap<Bytes, Value>,
    waiters: Waiters,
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

impl Database {
    // Initial pops and woken requests use the same ordered lookup under the
    // database lock. Stop at the first ready list or encountered wrong type.
    fn pop_ready<'key>(
        &mut self,
        keys: impl IntoIterator<Item = &'key Bytes>,
        side: Side,
    ) -> PopResult {
        for key in keys {
            if let Some(entry) = self.entries.get_mut(key) {
                let Value::List(list) = entry else {
                    return Err(WrongType);
                };
                let value = side.pop(list).expect("stored lists are nonempty");
                if list.is_empty() {
                    self.entries.remove(key);
                }
                return Ok(Some(Popped {
                    key: key.clone(),
                    value,
                }));
            }
        }
        Ok(None)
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
            .entry(key.clone())
            .or_insert_with(|| Value::List(VecDeque::new()));
        let Value::List(list) = entry else {
            return Err(WrongType);
        };
        for value in values {
            side.push(list, value);
        }
        // Redis replies with the length after the whole push, before serving pops.
        let length = list.len();
        while matches!(db.entries.get(&key), Some(Value::List(list)) if !list.is_empty()) {
            let Some(waiter) = db.waiters.take_first(&key) else {
                break;
            };
            if waiter.sender.is_closed() {
                continue;
            }
            if waiter
                .deadline
                .is_some_and(|deadline| deadline <= Instant::now())
            {
                let _ = waiter.sender.send(Ok(None));
                continue;
            }
            // A key may have changed type while this request was waiting.
            // Recheck all watched keys, not just the key that received the push.
            let side = waiter.side;
            let result = db.pop_ready(waiter.keys(), side);
            debug_assert!(!matches!(result, Ok(None)), "the pushed key is ready");
            // Claim, ordered recheck and delivery share one lock. If the client
            // disappears after we pop, restore its item before serving others.
            if let Err(Ok(Some(popped))) = waiter.sender.send(result) {
                let entry = db
                    .entries
                    .entry(popped.key)
                    .or_insert_with(|| Value::List(VecDeque::new()));
                let Value::List(list) = entry else {
                    unreachable!("no other command can replace this list under the lock");
                };
                side.push(list, popped.value);
            }
        }
        if matches!(db.entries.get(&key), Some(Value::List(list)) if list.is_empty()) {
            db.entries.remove(&key);
        }
        Ok(length)
    }

    pub fn begin_pop(
        self: &Arc<Self>,
        database: usize,
        keys: Vec<Bytes>,
        side: Side,
        deadline: Option<Instant>,
    ) -> Result<PopAttempt, WrongType> {
        let mut db = self.databases[database]
            .lock()
            .expect("database lock poisoned");
        if let Some(popped) = db.pop_ready(&keys, side)? {
            return Ok(PopAttempt::Ready(popped));
        }
        // Check all keys and register under one lock: no push can slip between.
        // Repeated keys keep their first position but need only one registration.
        // The command layer bounds the supplied keys to five.
        let mut unique_keys = Vec::new();
        for key in keys {
            if !unique_keys.contains(&key) {
                unique_keys.push(key);
            }
        }
        let (sender, receiver) = oneshot::channel();
        let id = db.waiters.register(unique_keys, side, deadline, sender);
        let pending = PendingPop::new(Arc::clone(self), database, id, receiver, deadline);
        Ok(PopAttempt::Waiting(pending))
    }

    pub fn remove_waiter(&self, database: usize, id: u64) -> bool {
        self.databases[database]
            .lock()
            .expect("database lock poisoned")
            .waiters
            .remove(id)
            .is_some()
    }

    #[cfg(test)]
    pub fn waiter_count(&self, database: usize, key: &[u8]) -> usize {
        let db = self.databases[database].lock().unwrap();
        db.waiters.count_for(key)
    }
}

#[cfg(test)]
mod tests;
