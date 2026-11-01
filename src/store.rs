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

// Both immediate and delayed pops report which key supplied the item.
#[derive(Debug)]
pub struct Popped {
    pub key: Bytes,
    pub value: Bytes,
}

pub enum PopAttempt {
    Ready(Popped),
    Waiting(PendingPop),
}

struct Waiter {
    keys: Vec<Bytes>,
    side: Side,
    deadline: Option<Instant>,
    sender: oneshot::Sender<Option<Popped>>,
}

#[derive(Default)]
struct Database {
    entries: HashMap<Bytes, Value>,
    // Each queue holds request IDs. The request and its sender are owned once.
    waiters_by_key: HashMap<Bytes, VecDeque<u64>>,
    waiters: HashMap<u64, Waiter>,
    next_waiter_id: u64,
}

impl Database {
    // Called only under this database's mutex. Removing the single request record
    // claims the wait, and removing its queue entries prevents a second delivery.
    // A push has already popped the ID from popped_key, so skip scanning that queue.
    fn take_waiter(&mut self, id: u64, popped_key: Option<&Bytes>) -> Option<Waiter> {
        let waiter = self.waiters.remove(&id)?;
        for key in &waiter.keys {
            if popped_key == Some(key) {
                continue;
            }
            if let Some(queue) = self.waiters_by_key.get_mut(key) {
                queue.retain(|queued_id| *queued_id != id);
                if queue.is_empty() {
                    self.waiters_by_key.remove(key);
                }
            }
        }
        Some(waiter)
    }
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
            let Some(id) = db
                .waiters_by_key
                .get_mut(&key)
                .and_then(VecDeque::pop_front)
            else {
                break;
            };
            if db.waiters_by_key[&key].is_empty() {
                db.waiters_by_key.remove(&key);
            }
            let waiter = db
                .take_waiter(id, Some(&key))
                .expect("queued IDs refer to registered requests");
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
            let Some(Value::List(list)) = db.entries.get_mut(&key) else {
                unreachable!("the push created a list under this lock");
            };
            let value = waiter.side.pop(list).expect("list is nonempty");
            let popped = Popped {
                key: key.clone(),
                value,
            };
            // send() is synchronous. Claim, all-key cleanup and delivery happen
            // under one lock, before another push or timeout can claim this ID.
            if let Err(Some(popped)) = waiter.sender.send(Some(popped)) {
                waiter.side.push(list, popped.value);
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
        // Check in argument order. A ready earlier list wins without inspecting
        // later keys; a string encountered before any ready list is WRONGTYPE.
        for key in &keys {
            if let Some(entry) = db.entries.get_mut(key) {
                let Value::List(list) = entry else {
                    return Err(WrongType);
                };
                let value = side.pop(list).expect("stored lists are nonempty");
                if list.is_empty() {
                    db.entries.remove(key);
                }
                return Ok(PopAttempt::Ready(Popped {
                    key: key.clone(),
                    value,
                }));
            }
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
        let id = db.next_waiter_id;
        db.next_waiter_id = id.checked_add(1).expect("waiter ID space exhausted");
        let (sender, receiver) = oneshot::channel();
        for key in &unique_keys {
            db.waiters_by_key
                .entry(key.clone())
                .or_default()
                .push_back(id);
        }
        db.waiters.insert(
            id,
            Waiter {
                keys: unique_keys,
                side,
                deadline,
                sender,
            },
        );
        let pending = PendingPop::new(Arc::clone(self), database, id, receiver, deadline);
        Ok(PopAttempt::Waiting(pending))
    }

    pub fn remove_waiter(&self, database: usize, id: u64) -> bool {
        self.databases[database]
            .lock()
            .expect("database lock poisoned")
            .take_waiter(id, None)
            .is_some()
    }

    #[cfg(test)]
    pub fn waiter_count(&self, database: usize, key: &[u8]) -> usize {
        let db = self.databases[database].lock().unwrap();
        db.waiters_by_key.get(key).map_or(0, VecDeque::len)
    }
}

#[cfg(test)]
mod tests;
