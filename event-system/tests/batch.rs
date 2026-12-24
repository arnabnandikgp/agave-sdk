#![cfg(target_os = "linux")]
mod common;

use {
    crate::common::{TEST_CONFIG, TEST_EVENT, TestContextBuilder, TestEvent},
    agave_event_system::{
        StreamConfig,
        publisher::PublishError,
        subscriber::{DecodedMessage, RecvTimeoutError, StreamExplorer, TryRecvError},
    },
    std::{
        num::NonZeroUsize,
        thread,
        time::{Duration, Instant},
    },
};

fn cap(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

#[test]
fn waits_only_for_the_first_message() {
    let ctx = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut tx, mut rx) = ctx.create_stream_with_subscriber::<TestEvent>();
    assert!(matches!(
        rx.try_recv_batch(cap(4)),
        Err(TryRecvError::Empty)
    ));
    let timeout = Duration::from_millis(1);
    let start = Instant::now();
    assert!(matches!(
        rx.recv_batch_timeout(cap(4), timeout),
        Err(RecvTimeoutError)
    ));
    assert!(start.elapsed() >= timeout);
    thread::scope(|scope| {
        scope.spawn(move || {
            thread::sleep(Duration::from_millis(10));
            tx.publish(&TEST_EVENT).unwrap();
        });
        let start = Instant::now();
        let b = rx
            .recv_batch_timeout(cap(4), Duration::from_secs(5))
            .unwrap();
        assert!(start.elapsed() < Duration::from_secs(4));
        assert_eq!(b.len(), 1);
        assert_eq!(b.get(0).unwrap().decode().unwrap(), TEST_EVENT);
    });
}

#[test]
fn partial_iteration_consumes_the_whole_reservation_and_wraps() {
    let ctx = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (factory, mut rx) = ctx.create_stream_factory_with_subscriber::<TestEvent>(StreamConfig {
        capacity: 4,
        ..TEST_CONFIG
    });
    let mut tx = factory.try_create_publisher().unwrap();
    for value in 0..4 {
        tx.publish(&TestEvent { value }).unwrap();
    }
    {
        let b = rx.try_recv_batch(cap(3)).unwrap();
        assert_eq!(b.iter().len(), 3);
        assert_eq!(b.get(0).unwrap().decode().unwrap().value, 0);
        assert!(b.get(3).is_none() && b.get(usize::MAX).is_none());
        assert!(matches!(
            tx.publish(&TEST_EVENT),
            Err(PublishError::FailedToSend)
        ));
        assert_eq!(b.lane_metadata().rejected_items(), 1);
        assert_eq!(b.get(0).unwrap().decode().unwrap().value, 0);
        // Leave 1 and 2 unread. Only 3 remains after drop.
    }
    for value in 4..7 {
        tx.publish(&TestEvent { value }).unwrap();
    }
    let b = rx.try_recv_batch(cap(32)).unwrap();
    assert_eq!(
        b.iter()
            .map(|item| item.decode().unwrap().value)
            .collect::<Vec<_>>(),
        [3, 4, 5, 6]
    );
    drop(b);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
}

#[test]
fn bounded_lane_rotation_and_dynamic_access() {
    let ctx = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (factory, mut rx) = ctx.create_stream_factory_with_subscriber::<TestEvent>(StreamConfig {
        publisher_slots: 2,
        subscriber_slots: 2,
        ..TEST_CONFIG
    });
    let mut dyn_rx = StreamExplorer::new(ctx.event_system_path())
        .available_streams()
        .next()
        .unwrap()
        .try_connect_dynamic()
        .unwrap();
    let mut hot = factory.try_create_publisher().unwrap();
    let mut sparse = factory.try_create_publisher().unwrap();
    for value in 0..4 {
        hot.publish(&TestEvent { value }).unwrap();
    }
    sparse.publish(&TEST_EVENT).unwrap();
    for (lane, expected) in [(0, vec![0, 1]), (1, vec![42]), (0, vec![2, 3])] {
        let b = rx.try_recv_batch(cap(2)).unwrap();
        assert_eq!(b.lane_metadata().lane(), lane);
        assert_eq!(
            b.iter()
                .map(|item| item.decode().unwrap().value)
                .collect::<Vec<_>>(),
            expected
        );
        let d = dyn_rx.recv_batch_timeout(cap(2), Duration::ZERO).unwrap();
        assert_eq!(d.lane_metadata().lane(), lane);
        assert_eq!(d.len(), b.len());
        for (item, typed) in d.iter().zip(b.iter()) {
            assert_eq!(item.payload(), typed.payload());
            assert!(matches!(
                item.decode().unwrap(),
                DecodedMessage::Struct { .. }
            ));
        }
    }
}

#[test]
fn decode_error_does_not_hide_the_next_item() {
    use {std::num::NonZeroU64, wincode_dynamic::SchemaDynamic};

    // The same u64 wire layout, with stricter validation on read.
    #[derive(wincode::SchemaRead)]
    struct Positive {
        value: NonZeroU64,
    }
    impl SchemaDynamic for Positive {
        fn schema() -> wincode_dynamic::RootSchema {
            TestEvent::schema()
        }
    }

    let ctx = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (factory, _rx) = ctx.create_stream_factory_with_subscriber::<TestEvent>(StreamConfig {
        subscriber_slots: 2,
        ..TEST_CONFIG
    });
    let mut strict = StreamExplorer::new(ctx.event_system_path())
        .available_streams()
        .next()
        .unwrap()
        .try_connect_typed::<Positive>()
        .unwrap();
    let mut tx = factory.try_create_publisher().unwrap();
    tx.publish(&TestEvent { value: 0 }).unwrap();
    tx.publish(&TEST_EVENT).unwrap();
    let batch = strict.try_recv_batch(cap(2)).unwrap();
    assert_eq!(batch.len(), 2);
    assert!(batch.get(0).unwrap().decode().is_err());
    assert_eq!(batch.get(1).unwrap().decode().unwrap().value.get(), 42);
    drop(batch);
    assert!(matches!(strict.try_recv(), Err(TryRecvError::Empty)));
}
