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
