use super::*;
use std::collections::VecDeque;

fn register(waiters: &mut Waiters, keys: &[&[u8]]) -> u64 {
    let (sender, _receiver) = oneshot::channel();
    waiters.register(
        keys.iter().map(|key| Bytes::copy_from_slice(key)).collect(),
        Side::Left,
        None,
        sender,
    )
}

// Check both directions and counts independently of register/remove's updates.
fn check_links(waiters: &Waiters) {
    for (key, queue) in &waiters.queues {
        let mut previous = None;
        let mut cursor = Some(queue.first);
        let mut count = 0;
        while let Some(id) = cursor {
            assert!(count < queue.len, "queue cycle or wrong length");
            let link = waiters.requests[&id]
                .links
                .iter()
                .find(|link| link.key == key)
                .unwrap();
            assert_eq!(link.previous, previous);
            previous = Some(id);
            cursor = link.next;
            count += 1;
        }
        assert_eq!(previous, Some(queue.last));
        assert_eq!(count, queue.len);
    }
    for (id, waiter) in &waiters.requests {
        for link in &waiter.links {
            let queue = &waiters.queues[&link.key];
            if let Some(previous) = link.previous {
                let neighbor = waiters.requests[&previous]
                    .links
                    .iter()
                    .find(|other| other.key == link.key)
                    .unwrap();
                assert_eq!(neighbor.next, Some(*id));
            } else {
                assert_eq!(queue.first, *id);
            }
            if let Some(next) = link.next {
                let neighbor = waiters.requests[&next]
                    .links
                    .iter()
                    .find(|other| other.key == link.key)
                    .unwrap();
                assert_eq!(neighbor.previous, Some(*id));
            } else {
                assert_eq!(queue.last, *id);
            }
        }
    }
}

#[test]
fn removing_head_middle_tail_and_last_keeps_fifo_and_all_key_links() {
    for removed_position in 0..4 {
        let mut waiters = Waiters::default();
        let ids: Vec<_> = (0..4)
            .map(|_| register(&mut waiters, &[b"a", b"b"]))
            .collect();
        let removed = ids[removed_position];
        assert!(waiters.remove(removed).is_some());
        assert!(waiters.remove(removed).is_none());
        check_links(&waiters);
        for expected in ids.into_iter().filter(|id| *id != removed) {
            assert_eq!(waiters.queues[b"a".as_slice()].first, expected);
            assert!(waiters.take_first(&Bytes::from_static(b"a")).is_some());
            check_links(&waiters);
        }
        assert!(waiters.is_empty());
    }
}

#[test]
fn completion_on_one_key_splices_middle_entry_out_of_another_queue() {
    let mut waiters = Waiters::default();
    let first = register(&mut waiters, &[b"a"]);
    let middle = register(&mut waiters, &[b"a", b"b"]);
    let last = register(&mut waiters, &[b"a"]);
    assert_eq!(waiters.queues[b"b".as_slice()].first, middle);
    waiters.take_first(&Bytes::from_static(b"b")).unwrap();
    check_links(&waiters);
    assert_eq!(waiters.count_for(b"a"), 2);
    assert_eq!(waiters.queues[b"a".as_slice()].first, first);
    waiters.take_first(&Bytes::from_static(b"a")).unwrap();
    assert_eq!(waiters.queues[b"a".as_slice()].first, last);
    waiters.take_first(&Bytes::from_static(b"a")).unwrap();
    assert!(waiters.is_empty());
}

#[test]
fn mixed_removal_and_delivery_agree_with_simple_fifo_model() {
    let mut waiters = Waiters::default();
    let mut model: HashMap<Bytes, VecDeque<u64>> = HashMap::new();
    let keys = [
        Bytes::from_static(b"a"),
        Bytes::from_static(b"b"),
        Bytes::from_static(b"c"),
    ];
    let mut ids = Vec::new();
    for index in 0..120 {
        let watched = vec![keys[index % 3].clone(), keys[(index + 1) % 3].clone()];
        let (sender, _receiver) = oneshot::channel();
        let id = waiters.register(watched.clone(), Side::Left, None, sender);
        for key in watched {
            model.entry(key).or_default().push_back(id);
        }
        ids.push(id);
    }
    for id in ids.iter().step_by(4) {
        waiters.remove(*id).unwrap();
        for queue in model.values_mut() {
            queue.retain(|queued| queued != id);
        }
        check_links(&waiters);
    }
    // Append after removals to exercise repaired tail links as well.
    for key in &keys {
        let id = register(&mut waiters, &[key]);
        model.entry(key.clone()).or_default().push_back(id);
    }
    for key in keys.iter().cycle().take(123) {
        let expected = model.get_mut(key).and_then(VecDeque::pop_front);
        let actual = waiters.queues.get(key).map(|queue| queue.first);
        assert_eq!(actual, expected);
        assert_eq!(waiters.take_first(key).is_some(), expected.is_some());
        if let Some(id) = expected {
            for queue in model.values_mut() {
                queue.retain(|queued| *queued != id);
            }
        }
        check_links(&waiters);
    }
    assert!(waiters.is_empty());
}
