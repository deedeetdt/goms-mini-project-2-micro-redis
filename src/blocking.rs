use std::sync::Arc;

use tokio::{
    sync::oneshot,
    time::{Instant, sleep_until},
};

use crate::store::{Popped, Store};

// Owns one registered request, which may appear in several key queues.
// Dropping it unregisters all keys, including when the connection task is
// cancelled or its client disconnects.
pub struct PendingPop {
    store: Arc<Store>,
    database: usize,
    id: u64,
    receiver: oneshot::Receiver<Option<Popped>>,
    deadline: Option<Instant>,
    registered: bool,
}

impl PendingPop {
    pub fn new(
        store: Arc<Store>,
        database: usize,
        id: u64,
        receiver: oneshot::Receiver<Option<Popped>>,
        deadline: Option<Instant>,
    ) -> Self {
        Self {
            store,
            database,
            id,
            receiver,
            deadline,
            registered: true,
        }
    }

    // No database lock is held while awaiting either the channel or the timer.
    pub async fn wait(mut self) -> Option<Popped> {
        let received = if let Some(deadline) = self.deadline {
            tokio::select! {
                received = &mut self.receiver => received,
                _ = sleep_until(deadline) => {
                    if self.store.remove_waiter(self.database, self.id) {
                        // Removing the registration under the lock wins the timeout race.
                        self.registered = false;
                        return None;
                    }
                    // A push already removed the registration and completed the
                    // channel. Keep that result, even if the timer is also ready.
                    (&mut self.receiver).await
                }
            }
        } else {
            (&mut self.receiver).await
        };
        let value =
            received.expect("a registered waiter is completed by a push or its own timeout");
        // Completed waits are already out of the queue. Avoid scanning other
        // clients' registrations when this object is dropped after success.
        self.registered = false;
        value
    }
}

impl Drop for PendingPop {
    fn drop(&mut self) {
        if self.registered {
            self.store.remove_waiter(self.database, self.id);
        }
    }
}
