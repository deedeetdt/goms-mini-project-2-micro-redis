use super::*;
use std::{sync::mpsc, thread, time::Duration};
use tokio::time::advance;

fn queued(store: &Arc<Store>, side: Side, deadline: Option<Instant>) -> PendingPop {
    match store
        .begin_pop(0, vec![Bytes::from_static(b"jobs")], side, deadline)
        .unwrap()
    {
        PopAttempt::Waiting(pending) => pending,
        PopAttempt::Ready(_) => panic!("expected an empty list and a registered waiter"),
    }
}

fn ready(store: &Arc<Store>, side: Side) -> Bytes {
    match store
        .begin_pop(0, vec![Bytes::from_static(b"jobs")], side, None)
        .unwrap()
    {
        PopAttempt::Ready(popped) => popped.value,
        PopAttempt::Waiting(_) => panic!("expected an available item"),
    }
}

#[test]
fn retaining_a_get_value_preserves_it_across_overwrite() {
    let store = Store::default();
    store.set(0, b"key".to_vec(), Bytes::from_static(b"before"));
    let snapshot = store.get(0, b"key").unwrap().unwrap();
    store.set(0, b"key".to_vec(), Bytes::from_static(b"after"));
    assert_eq!(snapshot.as_ref(), b"before");
    assert_eq!(store.get(0, b"key").unwrap().unwrap().as_ref(), b"after");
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
    drop(database_zero);
    worker.join().unwrap();
    result.expect("database 1 waited for database 0's lock");
}

#[tokio::test(start_paused = true)]
async fn fifo_waiters_see_the_whole_push_and_their_requested_ends() {
    let store = Arc::new(Store::default());
    let first = queued(&store, Side::Left, None);
    let second = queued(&store, Side::Right, None);
    assert_eq!(store.waiter_count(0, b"jobs"), 2);
    assert_eq!(store.exists(0, &[b"jobs".to_vec()]), 0);
    let values = vec![
        Bytes::from_static(b"a"),
        Bytes::from_static(b"b"),
        Bytes::from_static(b"c"),
    ];
    assert_eq!(
        store
            .push(0, Bytes::from_static(b"jobs"), values, Side::Left)
            .unwrap(),
        3
    );
    assert_eq!(delivered(first).await.value.as_ref(), b"c");
    assert_eq!(delivered(second).await.value.as_ref(), b"a");
    assert_eq!(ready(&store, Side::Left).as_ref(), b"b");
    assert_eq!(store.exists(0, &[b"jobs".to_vec()]), 0);
    assert_eq!(store.waiter_count(0, b"jobs"), 0);
}

#[tokio::test(start_paused = true)]
async fn zero_timeout_wait_and_delivery_before_await_do_not_lose_wakeups() {
    let store = Arc::new(Store::default());
    let pending = queued(&store, Side::Left, None);
    advance(Duration::from_secs(1000)).await;
    assert_eq!(store.waiter_count(0, b"jobs"), 1);
    store
        .push(
            0,
            Bytes::from_static(b"jobs"),
            vec![Bytes::from_static(b"value")],
            Side::Right,
        )
        .unwrap();
    // The channel retains the result even though this client has not awaited it yet.
    assert_eq!(delivered(pending).await.value.as_ref(), b"value");
}

#[tokio::test(start_paused = true)]
async fn timeout_removes_registration_without_needing_a_push() {
    let store = Arc::new(Store::default());
    let deadline = Instant::now() + Duration::from_millis(25);
    let pending = queued(&store, Side::Left, Some(deadline));
    assert!(waited(pending).await.is_none());
    assert!(Instant::now() >= deadline);
    assert_eq!(store.waiter_count(0, b"jobs"), 0);
    store
        .push(
            0,
            Bytes::from_static(b"jobs"),
            vec![Bytes::from_static(b"later")],
            Side::Right,
        )
        .unwrap();
    assert_eq!(ready(&store, Side::Left).as_ref(), b"later");
}

#[tokio::test(start_paused = true)]
async fn expired_waiter_does_not_take_an_item_when_its_timer_has_not_been_polled() {
    let store = Arc::new(Store::default());
    let deadline = Instant::now() + Duration::from_secs(1);
    let pending = queued(&store, Side::Left, Some(deadline));
    advance(Duration::from_secs(2)).await;
    store
        .push(
            0,
            Bytes::from_static(b"jobs"),
            vec![Bytes::from_static(b"later")],
            Side::Right,
        )
        .unwrap();
    assert!(waited(pending).await.is_none());
    assert_eq!(ready(&store, Side::Left).as_ref(), b"later");
}

#[tokio::test(start_paused = true)]
async fn successful_push_wins_even_if_the_client_polls_after_its_deadline() {
    let store = Arc::new(Store::default());
    let deadline = Instant::now() + Duration::from_secs(1);
    let pending = queued(&store, Side::Left, Some(deadline));
    store
        .push(
            0,
            Bytes::from_static(b"jobs"),
            vec![Bytes::from_static(b"claimed")],
            Side::Right,
        )
        .unwrap();
    advance(Duration::from_secs(2)).await;
    assert_eq!(delivered(pending).await.value.as_ref(), b"claimed");
    assert_eq!(store.exists(0, &[b"jobs".to_vec()]), 0);
}

#[tokio::test(start_paused = true)]
async fn cancelled_oldest_waiter_is_removed_and_next_waiter_keeps_priority() {
    let store = Arc::new(Store::default());
    let first = queued(&store, Side::Left, None);
    let second = queued(&store, Side::Left, None);
    drop(first);
    assert_eq!(store.waiter_count(0, b"jobs"), 1);
    store
        .push(
            0,
            Bytes::from_static(b"jobs"),
            vec![Bytes::from_static(b"next")],
            Side::Right,
        )
        .unwrap();
    assert_eq!(delivered(second).await.value.as_ref(), b"next");
    assert_eq!(store.waiter_count(0, b"jobs"), 0);
}

#[tokio::test(start_paused = true)]
async fn setting_a_waited_key_to_a_string_keeps_the_wait_until_timeout() {
    let store = Arc::new(Store::default());
    let deadline = Instant::now() + Duration::from_secs(1);
    let pending = queued(&store, Side::Left, Some(deadline));
    store.set(0, b"jobs".to_vec(), Bytes::from_static(b"text"));
    assert!(
        store
            .push(
                0,
                Bytes::from_static(b"jobs"),
                vec![Bytes::from_static(b"item")],
                Side::Right
            )
            .is_err()
    );
    assert!(waited(pending).await.is_none());
    assert_eq!(store.get(0, b"jobs").unwrap().unwrap().as_ref(), b"text");
}

#[tokio::test(start_paused = true)]
async fn expired_oldest_waiter_yields_to_the_next_live_waiter() {
    let store = Arc::new(Store::default());
    let first = queued(
        &store,
        Side::Left,
        Some(Instant::now() + Duration::from_secs(1)),
    );
    let second = queued(&store, Side::Left, None);
    advance(Duration::from_secs(2)).await;
    store
        .push(
            0,
            Bytes::from_static(b"jobs"),
            vec![Bytes::from_static(b"live")],
            Side::Right,
        )
        .unwrap();
    assert!(waited(first).await.is_none());
    assert_eq!(delivered(second).await.value.as_ref(), b"live");
    assert_eq!(store.waiter_count(0, b"jobs"), 0);
}

#[tokio::test(start_paused = true)]
async fn available_item_is_popped_immediately_even_with_an_elapsed_deadline() {
    let store = Arc::new(Store::default());
    store
        .push(
            0,
            Bytes::from_static(b"jobs"),
            vec![Bytes::from_static(b"ready")],
            Side::Right,
        )
        .unwrap();
    let attempt = store
        .begin_pop(
            0,
            vec![Bytes::from_static(b"jobs")],
            Side::Left,
            Some(Instant::now()),
        )
        .unwrap();
    match attempt {
        PopAttempt::Ready(popped) => assert_eq!(popped.value.as_ref(), b"ready"),
        PopAttempt::Waiting(_) => panic!("available data must not wait for a timer"),
    }
}

fn queued_on(
    store: &Arc<Store>,
    keys: &[&[u8]],
    side: Side,
    deadline: Option<Instant>,
) -> PendingPop {
    match store
        .begin_pop(
            0,
            keys.iter().map(|key| Bytes::copy_from_slice(key)).collect(),
            side,
            deadline,
        )
        .unwrap()
    {
        PopAttempt::Waiting(pending) => pending,
        PopAttempt::Ready(_) => panic!("expected registration on absent keys"),
    }
}

fn push_item(store: &Store, key: &'static [u8], value: &'static [u8]) {
    assert_eq!(
        store
            .push(
                0,
                Bytes::from_static(key),
                vec![Bytes::from_static(value)],
                Side::Right
            )
            .unwrap(),
        1
    );
}

fn assert_no_waiters(store: &Store) {
    let db = store.databases[0].lock().unwrap();
    assert!(db.waiters.is_empty(), "request record leaked");
}

// Bound even indefinite-pop tests so a lost delivery fails instead of hanging.
async fn pop_result(pending: PendingPop) -> PopResult {
    tokio::time::timeout(Duration::from_secs(3), pending.wait())
        .await
        .expect("request did not complete")
}

async fn waited(pending: PendingPop) -> Option<Popped> {
    pop_result(pending)
        .await
        .expect("unexpected pop type error")
}

async fn delivered(pending: PendingPop) -> Popped {
    waited(pending).await.expect("unexpected pop timeout")
}

#[tokio::test(start_paused = true)]
async fn duplicate_keys_register_once_and_success_removes_all_five_queues() {
    let store = Arc::new(Store::default());
    let pending = queued_on(&store, &[b"a", b"a", b"b", b"c", b"d"], Side::Right, None);
    assert_eq!(store.waiter_count(0, b"a"), 1);
    assert_eq!(store.databases[0].lock().unwrap().waiters.len(), 1);
    drop(pending);
    assert_no_waiters(&store);

    let pending = queued_on(&store, &[b"a", b"b", b"c", b"d", b"e"], Side::Right, None);
    for key in [b"a", b"b", b"c", b"d", b"e"] {
        assert_eq!(store.waiter_count(0, key), 1);
    }
    push_item(&store, b"e", b"chosen");
    // Cleanup is synchronous; it must precede polling the receiver.
    assert_no_waiters(&store);
    let popped = delivered(pending).await;
    assert_eq!(popped.key.as_ref(), b"e");
    assert_eq!(popped.value.as_ref(), b"chosen");
}

#[tokio::test(start_paused = true)]
async fn overlapping_waits_keep_fifo_priority_and_only_receive_one_item_each() {
    let store = Arc::new(Store::default());
    let oldest = queued_on(&store, &[b"a", b"b"], Side::Left, None);
    let middle = queued_on(&store, &[b"b", b"c"], Side::Right, None);
    let newest = queued_on(&store, &[b"a", b"c"], Side::Left, None);
    store
        .push(
            0,
            Bytes::from_static(b"b"),
            vec![Bytes::from_static(b"left"), Bytes::from_static(b"right")],
            Side::Right,
        )
        .unwrap();
    let first = delivered(oldest).await;
    let second = delivered(middle).await;
    assert_eq!(
        (first.key.as_ref(), first.value.as_ref()),
        (b"b".as_slice(), b"left".as_slice())
    );
    assert_eq!(
        (second.key.as_ref(), second.value.as_ref()),
        (b"b".as_slice(), b"right".as_slice())
    );
    assert_eq!(store.waiter_count(0, b"a"), 1);
    assert_eq!(store.waiter_count(0, b"c"), 1);
    push_item(&store, b"a", b"third");
    assert_eq!(delivered(newest).await.value.as_ref(), b"third");
    push_item(&store, b"c", b"kept");
    assert_eq!(store.exists(0, &[b"c".to_vec()]), 1);
    assert_no_waiters(&store);
}

#[tokio::test(start_paused = true)]
async fn timeout_and_drop_remove_every_key_without_affecting_other_waiters() {
    let store = Arc::new(Store::default());
    let timed = queued_on(
        &store,
        &[b"a", b"b", b"c"],
        Side::Left,
        Some(Instant::now() + Duration::from_secs(1)),
    );
    let cancelled = queued_on(&store, &[b"b", b"c"], Side::Left, None);
    let live = queued_on(&store, &[b"a", b"c"], Side::Left, None);
    drop(cancelled);
    assert!(waited(timed).await.is_none());
    assert_eq!(store.waiter_count(0, b"a"), 1);
    assert_eq!(store.waiter_count(0, b"b"), 0);
    assert_eq!(store.waiter_count(0, b"c"), 1);
    push_item(&store, b"b", b"kept");
    push_item(&store, b"c", b"live");
    assert_eq!(delivered(live).await.value.as_ref(), b"live");
    assert_eq!(store.exists(0, &[b"b".to_vec()]), 1);
    assert_no_waiters(&store);
}

#[tokio::test(start_paused = true)]
async fn expiry_observed_by_a_push_cleans_other_keys_before_serving_next_waiter() {
    let store = Arc::new(Store::default());
    let expired = queued_on(
        &store,
        &[b"a", b"b"],
        Side::Left,
        Some(Instant::now() + Duration::from_secs(1)),
    );
    let live = queued_on(&store, &[b"b", b"c"], Side::Left, None);
    advance(Duration::from_secs(2)).await;
    push_item(&store, b"b", b"live");
    assert!(waited(expired).await.is_none());
    assert_eq!(delivered(live).await.value.as_ref(), b"live");
    assert_no_waiters(&store);
    push_item(&store, b"a", b"kept");
    assert_eq!(store.exists(0, &[b"a".to_vec()]), 1);
}

#[tokio::test(start_paused = true)]
async fn multi_key_delivery_wins_before_deadline_even_when_polled_late() {
    let store = Arc::new(Store::default());
    let pending = queued_on(
        &store,
        &[b"a", b"b"],
        Side::Left,
        Some(Instant::now() + Duration::from_secs(1)),
    );
    push_item(&store, b"b", b"claimed");
    advance(Duration::from_secs(2)).await;
    let popped = delivered(pending).await;
    assert_eq!(
        (popped.key.as_ref(), popped.value.as_ref()),
        (b"b".as_slice(), b"claimed".as_slice())
    );
    assert_no_waiters(&store);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_pushes_to_different_keys_claim_one_request_once() {
    // Every request is registered before two OS threads compete for its DB lock.
    // Either key may win; the other item must remain available exactly once.
    for _ in 0..20 {
        let store = Arc::new(Store::default());
        let pending = queued_on(&store, &[b"a", b"b"], Side::Left, None);
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let (finished, received) = mpsc::channel();
        let mut workers = Vec::new();
        for (key, value) in [(b"a".as_slice(), b"one".as_slice()), (b"b", b"two")] {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            let finished = finished.clone();
            workers.push(thread::spawn(move || {
                barrier.wait();
                push_item(&store, key, value);
                finished.send(()).unwrap();
            }));
        }
        barrier.wait();
        for _ in 0..2 {
            received
                .recv_timeout(Duration::from_secs(3))
                .expect("push failed to finish");
        }
        for worker in workers {
            worker.join().unwrap();
        }
        let first = delivered(pending).await;
        assert_no_waiters(&store);
        let PopAttempt::Ready(second) = store
            .begin_pop(
                0,
                vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
                Side::Left,
                None,
            )
            .unwrap()
        else {
            panic!("losing push lost its item");
        };
        let mut results = vec![(first.key, first.value), (second.key, second.value)];
        results.sort();
        assert_eq!(
            results,
            vec![
                (Bytes::from_static(b"a"), Bytes::from_static(b"one")),
                (Bytes::from_static(b"b"), Bytes::from_static(b"two"))
            ]
        );
        assert_eq!(store.exists(0, &[b"a".to_vec(), b"b".to_vec()]), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn blocked_pop_rechecks_earlier_wrong_type_keys_and_preserves_pushed_items() {
    for side in [Side::Left, Side::Right] {
        let store = Arc::new(Store::default());
        let pending = queued_on(&store, &[b"a", b"b"], side, None);
        store.set(0, b"a".to_vec(), Bytes::from_static(b"text"));
        push_item(&store, b"b", b"item");
        // The earlier watched key is now a string: waking this request must
        // report WRONGTYPE without consuming the item pushed to the later key.
        assert_eq!(store.exists(0, &[b"b".to_vec()]), 1);
        assert!(matches!(pop_result(pending).await, Err(WrongType)));
        let PopAttempt::Ready(kept) = store
            .begin_pop(0, vec![Bytes::from_static(b"b")], Side::Left, None)
            .unwrap()
        else {
            panic!("pushed item was lost");
        };
        assert_eq!(kept.value.as_ref(), b"item");
        assert_eq!(store.get(0, b"a").unwrap().unwrap().as_ref(), b"text");
        assert_no_waiters(&store);
    }
}

#[tokio::test(start_paused = true)]
async fn blocked_pop_uses_an_earlier_ready_list_before_a_later_wrong_type_key() {
    for side in [Side::Left, Side::Right] {
        let store = Arc::new(Store::default());
        let pending = queued_on(&store, &[b"a", b"b"], side, None);
        store.set(0, b"b".to_vec(), Bytes::from_static(b"text"));
        assert_eq!(
            store
                .push(
                    0,
                    Bytes::from_static(b"a"),
                    vec![Bytes::from_static(b"first"), Bytes::from_static(b"last")],
                    Side::Right
                )
                .unwrap(),
            2
        );
        let popped = delivered(pending).await;
        let (expected, remaining) = match side {
            Side::Left => (b"first".as_slice(), b"last".as_slice()),
            Side::Right => (b"last".as_slice(), b"first".as_slice()),
        };
        assert_eq!(popped.key.as_ref(), b"a");
        assert_eq!(popped.value.as_ref(), expected);
        let PopAttempt::Ready(kept) = store
            .begin_pop(0, vec![Bytes::from_static(b"a")], side, None)
            .unwrap()
        else {
            panic!("remaining list item was lost");
        };
        assert_eq!(kept.value.as_ref(), remaining);
        assert_eq!(store.get(0, b"b").unwrap().unwrap().as_ref(), b"text");
        assert_no_waiters(&store);
    }
}

#[tokio::test(start_paused = true)]
async fn blocked_type_error_leaves_items_for_the_next_fifo_waiters() {
    let store = Arc::new(Store::default());
    let invalid = queued_on(&store, &[b"a", b"b", b"c", b"d", b"e"], Side::Left, None);
    let next = queued_on(&store, &[b"b", b"c"], Side::Left, None);
    let last = queued_on(&store, &[b"b", b"d"], Side::Right, None);
    store.set(0, b"a".to_vec(), Bytes::from_static(b"text"));
    assert_eq!(
        store
            .push(
                0,
                Bytes::from_static(b"b"),
                vec![Bytes::from_static(b"first"), Bytes::from_static(b"last")],
                Side::Right
            )
            .unwrap(),
        2
    );
    assert!(matches!(pop_result(invalid).await, Err(WrongType)));
    assert_eq!(delivered(next).await.value.as_ref(), b"first");
    assert_eq!(delivered(last).await.value.as_ref(), b"last");
    assert_eq!(store.exists(0, &[b"b".to_vec()]), 0);
    assert_no_waiters(&store);
}

#[tokio::test(start_paused = true)]
async fn expired_waiter_times_out_before_a_later_type_error_and_preserves_fifo() {
    let store = Arc::new(Store::default());
    let timed = queued_on(
        &store,
        &[b"a", b"b"],
        Side::Left,
        Some(Instant::now() + Duration::from_secs(1)),
    );
    store.set(0, b"a".to_vec(), Bytes::from_static(b"text"));
    advance(Duration::from_secs(2)).await;
    let live = queued_on(&store, &[b"b"], Side::Left, None);
    push_item(&store, b"b", b"live");
    assert!(matches!(pop_result(timed).await, Ok(None)));
    assert_eq!(delivered(live).await.value.as_ref(), b"live");
    assert_no_waiters(&store);
}

#[tokio::test(start_paused = true)]
async fn completed_type_error_wins_even_if_the_client_polls_after_its_deadline() {
    let store = Arc::new(Store::default());
    let pending = queued_on(
        &store,
        &[b"a", b"b"],
        Side::Left,
        Some(Instant::now() + Duration::from_secs(1)),
    );
    store.set(0, b"a".to_vec(), Bytes::from_static(b"text"));
    push_item(&store, b"b", b"kept");
    advance(Duration::from_secs(2)).await;
    assert!(matches!(pop_result(pending).await, Err(WrongType)));
    assert_eq!(store.exists(0, &[b"b".to_vec()]), 1);
    assert_no_waiters(&store);
}

#[tokio::test]
async fn multi_key_waiters_in_all_sixteen_databases_receive_only_their_own_values() {
    let store = Arc::new(Store::default());
    let mut pending = Vec::new();
    for database in 0..DATABASE_COUNT {
        match store
            .begin_pop(
                database,
                vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")],
                Side::Left,
                None,
            )
            .unwrap()
        {
            PopAttempt::Waiting(wait) => pending.push(wait),
            PopAttempt::Ready(_) => panic!("expected empty database"),
        }
        assert_eq!(store.waiter_count(database, b"a"), 1);
        assert_eq!(store.waiter_count(database, b"b"), 1);
    }
    for database in 0..DATABASE_COUNT {
        store
            .push(
                database,
                Bytes::from_static(b"b"),
                vec![Bytes::from(database.to_string())],
                Side::Right,
            )
            .unwrap();
    }
    for (database, wait) in pending.into_iter().enumerate() {
        let popped = delivered(wait).await;
        assert_eq!(popped.key.as_ref(), b"b");
        assert_eq!(popped.value.as_ref(), database.to_string().as_bytes());
        assert!(store.databases[database].lock().unwrap().waiters.is_empty());
    }
}
