use std::collections::HashMap;

use bytes::Bytes;
use tokio::{sync::oneshot, time::Instant};

use super::{PopResult, Side};

// One record owns the sender. Each watched key contributes a link in its FIFO.
pub(super) struct Waiter {
    links: Vec<Link>,
    pub side: Side,
    pub deadline: Option<Instant>,
    pub sender: oneshot::Sender<PopResult>,
}

impl Waiter {
    // Links retain the caller's key order, with duplicate keys removed.
    pub fn keys(&self) -> impl Iterator<Item = &Bytes> {
        self.links.iter().map(|link| &link.key)
    }
}

struct Link {
    key: Bytes,
    previous: Option<u64>,
    next: Option<u64>,
}

// Only nonempty queues are stored, so first/last always name live requests.
struct Queue {
    first: u64,
    last: u64,
    len: usize,
}

#[derive(Default)]
pub(super) struct Waiters {
    requests: HashMap<u64, Waiter>,
    queues: HashMap<Bytes, Queue>,
    next_id: u64,
}

impl Waiters {
    // All methods run under the owning database's mutex. Keys are unique and
    // bounded to five by Store::begin_pop and the command's validation.
    pub fn register(
        &mut self,
        keys: Vec<Bytes>,
        side: Side,
        deadline: Option<Instant>,
        sender: oneshot::Sender<PopResult>,
    ) -> u64 {
        let id = self.next_id;
        self.next_id = id.checked_add(1).expect("waiter ID space exhausted");
        let mut links = Vec::with_capacity(keys.len());
        for key in keys {
            let previous = if let Some(queue) = self.queues.get_mut(&key) {
                let previous = queue.last;
                queue.last = id;
                queue.len += 1;
                Some(previous)
            } else {
                self.queues.insert(
                    key.clone(),
                    Queue {
                        first: id,
                        last: id,
                        len: 1,
                    },
                );
                None
            };
            if let Some(previous) = previous {
                self.link_mut(previous, &key).next = Some(id);
            }
            links.push(Link {
                key,
                previous,
                next: None,
            });
        }
        self.requests.insert(
            id,
            Waiter {
                links,
                side,
                deadline,
                sender,
            },
        );
        id
    }

    pub fn take_first(&mut self, key: &Bytes) -> Option<Waiter> {
        let id = self.queues.get(key)?.first;
        Some(
            self.remove(id)
                .expect("queue heads name registered requests"),
        )
    }

    // Claim the request once, then splice each of its links out of its queue.
    // For A -> id -> B, update A.next and B.previous instead of searching.
    pub fn remove(&mut self, id: u64) -> Option<Waiter> {
        let waiter = self.requests.remove(&id)?;
        for link in &waiter.links {
            if let Some(previous) = link.previous {
                self.link_mut(previous, &link.key).next = link.next;
            }
            if let Some(next) = link.next {
                self.link_mut(next, &link.key).previous = link.previous;
            }
            let queue = self
                .queues
                .get_mut(&link.key)
                .expect("registered key has a queue");
            queue.len -= 1;
            if queue.len == 0 {
                self.queues.remove(&link.key);
            } else {
                if link.previous.is_none() {
                    queue.first = link.next.expect("remaining queue has a first request");
                }
                if link.next.is_none() {
                    queue.last = link.previous.expect("remaining queue has a last request");
                }
            }
        }
        Some(waiter)
    }

    fn link_mut(&mut self, id: u64, key: &Bytes) -> &mut Link {
        // This search checks at most five links belonging to one known neighbor;
        // its cost does not grow with the number of waiting clients.
        self.requests
            .get_mut(&id)
            .expect("neighbor is registered")
            .links
            .iter_mut()
            .find(|link| link.key == key)
            .expect("neighbor watches the same key")
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.requests.len()
    }

    #[cfg(test)]
    pub fn count_for(&self, key: &[u8]) -> usize {
        self.queues.get(key).map_or(0, |queue| queue.len)
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.requests.is_empty() && self.queues.is_empty()
    }
}

#[cfg(test)]
mod tests;
