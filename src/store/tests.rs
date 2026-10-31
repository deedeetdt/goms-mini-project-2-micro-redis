use super::*;
use std::{sync::mpsc, thread, time::Duration};
use tokio::time::advance;

fn queued(store: &Arc<Store>, side: Side, deadline: Option<Instant>) -> PendingPop {
    match store
        .begin_pop(0, Bytes::from_static(b"jobs"), side, deadline)
        .unwrap()
    {
        PopAttempt::Waiting(pending) => pending,
        PopAttempt::Ready(_) => panic!("expected an empty list and a registered waiter"),
    }
}

fn ready(store: &Arc<Store>, side: Side) -> Bytes {
    match store
        .begin_pop(0, Bytes::from_static(b"jobs"), side, None)
        .unwrap()
    {
        PopAttempt::Ready(value) => value,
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
    assert_eq!(first.wait().await.unwrap().as_ref(), b"c");
    assert_eq!(second.wait().await.unwrap().as_ref(), b"a");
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
    assert_eq!(pending.wait().await.unwrap().as_ref(), b"value");
}

#[tokio::test(start_paused = true)]
async fn timeout_removes_registration_without_needing_a_push() {
    let store = Arc::new(Store::default());
    let deadline = Instant::now() + Duration::from_millis(25);
    let pending = queued(&store, Side::Left, Some(deadline));
    assert!(pending.wait().await.is_none());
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
    assert!(pending.wait().await.is_none());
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
    assert_eq!(pending.wait().await.unwrap().as_ref(), b"claimed");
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
    assert_eq!(second.wait().await.unwrap().as_ref(), b"next");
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
    assert!(pending.wait().await.is_none());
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
    assert!(first.wait().await.is_none());
    assert_eq!(second.wait().await.unwrap().as_ref(), b"live");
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
            Bytes::from_static(b"jobs"),
            Side::Left,
            Some(Instant::now()),
        )
        .unwrap();
    match attempt {
        PopAttempt::Ready(value) => assert_eq!(value.as_ref(), b"ready"),
        PopAttempt::Waiting(_) => panic!("available data must not wait for a timer"),
    }
}
