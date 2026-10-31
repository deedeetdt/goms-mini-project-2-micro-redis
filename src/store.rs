use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use tokio::{sync::oneshot, time::Instant};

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

pub enum PopAttempt {
    Ready(Bytes),
    Waiting(PendingPop),
}

struct Waiter {
    id: u64,
    side: Side,
    deadline: Option<Instant>,
    sender: oneshot::Sender<Option<Bytes>>,
}

#[derive(Default)]
struct Database {
    entries: HashMap<Bytes, Value>,
    waiters: HashMap<Bytes, VecDeque<Waiter>>,
    next_waiter_id: u64,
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
        let Database {
            entries, waiters, ..
        } = &mut *db;
        let entry = entries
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
        if let Some(queue) = waiters.get_mut(&key) {
            while !list.is_empty() {
                let Some(waiter) = queue.pop_front() else {
                    break;
                };
                if waiter.sender.is_closed() {
                    continue;
                }
                if waiter
                    .deadline
                    .is_some_and(|deadline| deadline <= Instant::now())
                {
                    let _ = waiter.sender.send(None);
                    continue;
                }
                let value = waiter.side.pop(list).expect("list is nonempty");
                // send() is synchronous: selection and delivery are committed
                // under one lock, before timeout/cancellation can remove the waiter.
                if let Err(Some(value)) = waiter.sender.send(Some(value)) {
                    waiter.side.push(list, value);
                }
            }
            if queue.is_empty() {
                waiters.remove(&key);
            }
        }
        if list.is_empty() {
            entries.remove(&key);
        }
        Ok(length)
    }

    pub fn begin_pop(
        self: &Arc<Self>,
        database: usize,
        key: Bytes,
        side: Side,
        deadline: Option<Instant>,
    ) -> Result<PopAttempt, WrongType> {
        let mut db = self.databases[database]
            .lock()
            .expect("database lock poisoned");
        if let Some(entry) = db.entries.get_mut(&key) {
            let Value::List(list) = entry else {
                return Err(WrongType);
            };
            let value = side.pop(list).expect("stored lists are nonempty");
            if list.is_empty() {
                db.entries.remove(&key);
            }
            return Ok(PopAttempt::Ready(value));
        }
        // The empty check and FIFO registration share this lock. A push cannot
        // slip between them and leave the client asleep with an available item.
        let id = db.next_waiter_id;
        db.next_waiter_id = id.checked_add(1).expect("waiter ID space exhausted");
        let (sender, receiver) = oneshot::channel();
        db.waiters
            .entry(key.clone())
            .or_default()
            .push_back(Waiter {
                id,
                side,
                deadline,
                sender,
            });
        let pending = PendingPop::new(Arc::clone(self), database, key, id, receiver, deadline);
        Ok(PopAttempt::Waiting(pending))
    }

    pub fn remove_waiter(&self, database: usize, key: &[u8], id: u64) -> bool {
        let mut db = self.databases[database]
            .lock()
            .expect("database lock poisoned");
        let Some(queue) = db.waiters.get_mut(key) else {
            return false;
        };
        let previous_length = queue.len();
        queue.retain(|waiter| waiter.id != id);
        let removed = queue.len() != previous_length;
        if queue.is_empty() {
            db.waiters.remove(key);
        }
        removed
    }

    #[cfg(test)]
    pub fn waiter_count(&self, database: usize, key: &[u8]) -> usize {
        let db = self.databases[database].lock().unwrap();
        db.waiters.get(key).map_or(0, VecDeque::len)
    }
}

#[cfg(test)]
mod tests;
