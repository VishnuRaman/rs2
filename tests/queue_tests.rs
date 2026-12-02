use futures_util::StreamExt;
use rs2_stream::queue::{Queue, QueueError};
use tokio::runtime::Runtime;

#[test]
fn test_queue_basic() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(3);

        // Enqueue some items
        assert!(queue.enqueue(1).await.is_ok());
        assert!(queue.enqueue(2).await.is_ok());
        assert!(queue.enqueue(3).await.is_ok());

        // Dequeue items - collect from the rs2_stream
        let mut dequeue_stream = queue.dequeue();
        assert_eq!(dequeue_stream.next().await.unwrap(), 1);
        assert_eq!(dequeue_stream.next().await.unwrap(), 2);
        assert_eq!(dequeue_stream.next().await.unwrap(), 3);
    });
}

#[test]
fn test_queue_try_enqueue() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(2);

        // Fill the queue
        assert!(queue.try_enqueue(1).is_ok());
        assert!(queue.try_enqueue(2).is_ok());

        // A full bounded queue must report Full — the caller's cue to back
        // off — not a generic failure. ("Any error is fine" would also accept
        // Closed, which means something else entirely.)
        assert_eq!(queue.try_enqueue(3), Err(QueueError::Full));

        // Draining one slot makes try_enqueue succeed again.
        let mut dq = queue.dequeue();
        assert_eq!(dq.next().await, Some(1));
        assert!(queue.try_enqueue(3).is_ok());
    });
}

#[test]
fn test_queue_close() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(3);

        // Enqueue some items
        assert!(queue.enqueue(1).await.is_ok());
        assert!(queue.enqueue(2).await.is_ok());

        // Close the queue
        queue.close();

        // Enqueue after close must report Closed specifically.
        assert_eq!(queue.enqueue(3).await, Err(QueueError::Closed));
        assert_eq!(queue.try_enqueue(4), Err(QueueError::Closed));

        // Items enqueued before the close still drain...
        let mut dequeue_stream = queue.dequeue();
        assert_eq!(dequeue_stream.next().await.unwrap(), 1);
        assert_eq!(dequeue_stream.next().await.unwrap(), 2);

        // ...and then the stream ENDS. close() is graceful shutdown: without
        // this, every consumer of a closed-and-drained queue hangs forever.
        // (Previously untested — the old test stopped after two items.)
        assert_eq!(dequeue_stream.next().await, None);
    });
}

#[test]
fn test_queue_unbounded() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::unbounded();

        // Enqueue many items (should not fail for unbounded)
        for i in 0..100 {
            // Reduced from 1000 for faster testing
            assert!(queue.enqueue(i).await.is_ok());
        }

        // Dequeue all items
        let mut dequeue_stream = queue.dequeue();
        for i in 0..100 {
            assert_eq!(dequeue_stream.next().await.unwrap(), i);
        }
    });
}

#[test]
fn test_queue_try_enqueue_unbounded() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::unbounded();

        // For unbounded queues, try_enqueue should always succeed
        for i in 0..50 {
            // Reduced for faster testing
            assert!(queue.try_enqueue(i).is_ok());
        }

        // Verify all items were enqueued
        let mut dequeue_stream = queue.dequeue();
        for i in 0..50 {
            assert_eq!(dequeue_stream.next().await.unwrap(), i);
        }
    });
}

#[test]
fn test_queue_close_unbounded() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::unbounded();

        // Enqueue some items
        assert!(queue.enqueue(1).await.is_ok());
        assert!(queue.enqueue(2).await.is_ok());

        // Close the queue
        queue.close();

        // Try to enqueue after closing - should fail
        let result = queue.enqueue(3).await;
        assert!(result.is_err());

        // Try_enqueue should also fail after closing
        let result = queue.try_enqueue(4);
        assert!(result.is_err());
    });
}

#[test]
fn test_queue_capacity() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(2);

        if let Some(cap) = queue.capacity() {
            assert_eq!(cap, 2);
        }

        let unbounded_queue = Queue::<i32>::unbounded();
        assert_eq!(unbounded_queue.capacity(), None);
    });
}

#[test]
fn test_queue_is_empty() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(3);

        assert!(queue.is_empty());

        queue.enqueue(1).await.unwrap();
        assert!(!queue.is_empty());

        let mut dequeue_stream = queue.dequeue();
        dequeue_stream.next().await.unwrap();
        assert!(queue.is_empty());
    });
}

#[test]
fn test_queue_len() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(5);

        assert_eq!(queue.len(), 0);

        queue.enqueue(1).await.unwrap();
        queue.enqueue(2).await.unwrap();
        assert_eq!(queue.len(), 2);

        let mut dequeue_stream = queue.dequeue();
        dequeue_stream.next().await.unwrap();
        assert_eq!(queue.len(), 1);

        dequeue_stream.next().await.unwrap();
        assert_eq!(queue.len(), 0);
    });
}

#[test]
fn test_queue_dequeue_empty() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(3);

        // Dequeue from empty queue should either block indefinitely or return None
        // Using a timeout to test this behavior
        let mut dequeue_stream = queue.dequeue();
        let result =
            tokio::time::timeout(std::time::Duration::from_millis(100), dequeue_stream.next())
                .await;

        // Should timeout because queue is empty and dequeue blocks
        assert!(
            result.is_err(),
            "dequeue() should block/timeout on empty queue"
        );
    });
}

#[test]
fn test_queue_stream_multiple_items() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(5);

        // Enqueue items
        for i in 1..=5 {
            queue.enqueue(i).await.unwrap();
        }

        // Collect all items from the dequeue rs2_stream
        let items: Vec<i32> = queue.dequeue().take(5).collect().await;
        assert_eq!(items, vec![1, 2, 3, 4, 5]);
    });
}

#[test]
fn test_queue_concurrent_access() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(10);

        // Spawn a task to enqueue items
        let queue_clone = queue.clone();
        let enqueue_task = tokio::spawn(async move {
            for i in 1..=10 {
                queue_clone.enqueue(i).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        });

        // Collect items as they become available
        let mut dequeue_stream = queue.dequeue();
        let mut collected = Vec::new();

        for _ in 0..10 {
            if let Some(item) = dequeue_stream.next().await {
                collected.push(item);
            }
        }

        enqueue_task.await.unwrap();

        assert_eq!(collected.len(), 10);
        assert_eq!(collected, (1..=10).collect::<Vec<i32>>());
    });
}


#[test]
fn test_close_is_not_blocked_by_a_parked_producer() {
    // enqueue used to hold the sender mutex ACROSS its await: a producer
    // parked on a full queue kept the lock, close() needed the same lock, and
    // graceful shutdown deadlocked in exactly the situation it exists for —
    // full queue, stalled consumer. try_enqueue blocked the same way.
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(1);
        queue.enqueue(1).await.unwrap(); // full

        let q2 = queue.clone();
        let producer = tokio::spawn(async move {
            let _ = q2.enqueue(2).await; // parks awaiting space
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        // close() and try_enqueue are sync now: the deadlock this test was
        // born from (both awaiting a mutex a parked enqueue held) is no longer
        // expressible — a sync fn cannot wait on anything. The watchdog
        // timeouts that used to guard this are gone because the type system
        // took over their job.
        queue.close();
        assert_eq!(queue.try_enqueue(9), Err(QueueError::Closed));

        // The parked producer's item is in flight on a cloned sender: once the
        // consumer makes room it lands, and only then does the stream end.
        let mut dq = queue.dequeue();
        assert_eq!(dq.next().await, Some(1));
        assert_eq!(dq.next().await, Some(2), "in-flight enqueue completes across close");
        assert_eq!(dq.next().await, None, "then the stream ends");
        producer.await.unwrap();
    });
}

#[test]
fn test_competing_consumers_each_item_delivered_once() {
    // Two dequeue() streams compete for the same queue: items may go to
    // either, but every item goes to exactly one.
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<u32>::bounded(64);
        for i in 0..40 {
            queue.enqueue(i).await.unwrap();
        }
        queue.close();

        let mut a = queue.dequeue();
        let mut b = queue.dequeue();
        let (mut got_a, mut got_b) = (Vec::new(), Vec::new());
        loop {
            tokio::select! {
                x = a.next() => match x { Some(v) => got_a.push(v), None => break },
                y = b.next() => match y { Some(v) => got_b.push(v), None => break },
            }
        }
        // One stream saw the end; drain the other.
        while let Some(v) = a.next().await { got_a.push(v); }
        while let Some(v) = b.next().await { got_b.push(v); }

        let mut all: Vec<u32> = got_a.iter().chain(got_b.iter()).copied().collect();
        all.sort_unstable();
        assert_eq!(all, (0..40).collect::<Vec<_>>(), "exactly-once across consumers");
    });
}

#[test]
fn test_len_stays_accurate_through_close_and_drain() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let queue = Queue::<i32>::bounded(8);
        for i in 0..5 { queue.enqueue(i).await.unwrap(); }
        assert_eq!(queue.len(), 5);

        queue.close();
        assert_eq!(queue.len(), 5, "close drops no items");

        let mut dq = queue.dequeue();
        for _ in 0..5 { dq.next().await.unwrap(); }
        assert_eq!(queue.len(), 0);
        assert!(queue.is_empty());
        assert_eq!(dq.next().await, None);
    });
}
