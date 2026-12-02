use futures_util::StreamExt;
use rs2_stream::priority_queue::PriorityQueue;
use rs2_stream::queue::QueueError;
use std::time::Duration;

#[tokio::test]
async fn priority_orders_highest_first_fifo_within_level() {
    // Buffer big enough for everything: pure priority semantics. Highest
    // priority first; FIFO (by enqueue order) within a level.
    let q: PriorityQueue<&str, u8> = PriorityQueue::bounded(16, 16);
    q.try_enqueue("low-1", 1).unwrap();
    q.try_enqueue("high-1", 9).unwrap();
    q.try_enqueue("mid-1", 5).unwrap();
    q.try_enqueue("high-2", 9).unwrap();
    q.try_enqueue("low-2", 1).unwrap();
    q.close();

    let out: Vec<&str> = q.dequeue().collect().await;
    assert_eq!(
        out,
        vec!["high-1", "high-2", "mid-1", "low-1", "low-2"],
        "priority desc, FIFO within equal priority"
    );
}

#[tokio::test]
async fn overflow_tier_takes_over_when_the_buffer_fills() {
    // Buffer of 2: the first two land in the priority tier, the rest overflow
    // FIFO. Dequeue drains the buffer (priority-ordered) before the overflow.
    let q: PriorityQueue<u32, u8> = PriorityQueue::bounded(16, 2);
    q.try_enqueue(1, 1).unwrap(); // buffer
    q.try_enqueue(2, 9).unwrap(); // buffer
    q.try_enqueue(3, 9).unwrap(); // overflow (despite high priority!)
    q.try_enqueue(4, 5).unwrap(); // overflow
    q.close();

    let out: Vec<u32> = q.dequeue().collect().await;
    assert_eq!(
        out,
        vec![2, 1, 3, 4],
        "buffer drains by priority first; overflow stays FIFO regardless of priority"
    );
}

#[tokio::test]
async fn try_enqueue_reports_full_when_both_tiers_are_full() {
    let q: PriorityQueue<u32, u8> = PriorityQueue::bounded(1, 1);
    q.try_enqueue(1, 1).unwrap(); // buffer
    q.try_enqueue(2, 1).unwrap(); // overflow slot
    assert_eq!(
        q.try_enqueue(3, 1),
        Err(QueueError::Full),
        "a full two-tier queue must say Full, not wait"
    );
    assert_eq!(q.len(), 2);
}

#[tokio::test]
async fn close_terminates_the_stream_after_draining() {
    let q: PriorityQueue<u32, u8> = PriorityQueue::bounded(8, 2);
    q.try_enqueue(10, 1).unwrap();
    q.try_enqueue(20, 2).unwrap();
    q.try_enqueue(30, 1).unwrap(); // overflow
    q.close();
    assert_eq!(q.try_enqueue(99, 9), Err(QueueError::Closed));

    let mut s = Box::pin(q.dequeue());
    assert_eq!(s.next().await, Some(20));
    assert_eq!(s.next().await, Some(10));
    assert_eq!(s.next().await, Some(30));
    let end = tokio::time::timeout(Duration::from_secs(2), s.next())
        .await
        .expect("stream must terminate after close+drain, not hang");
    assert_eq!(end, None);
}

#[tokio::test]
async fn late_buffer_arrivals_preempt_the_overflow_tier() {
    // An item added to the priority buffer between polls is served before
    // further overflow items: the buffer is re-checked on every pull.
    let q: PriorityQueue<&str, u8> = PriorityQueue::bounded(8, 1);
    q.try_enqueue("buffered", 5).unwrap(); // buffer (now full)
    q.try_enqueue("overflow-1", 5).unwrap();
    q.try_enqueue("overflow-2", 5).unwrap();

    let mut s = Box::pin(q.dequeue());
    assert_eq!(s.next().await, Some("buffered")); // buffer freed
    q.try_enqueue("late-vip", 9).unwrap(); // lands in buffer
    assert_eq!(
        s.next().await,
        Some("late-vip"),
        "a buffered arrival must preempt queued overflow items"
    );
    assert_eq!(s.next().await, Some("overflow-1"));
    assert_eq!(s.next().await, Some("overflow-2"));
    q.close();
}

#[tokio::test]
async fn len_counts_both_tiers() {
    let q: PriorityQueue<u32, u8> = PriorityQueue::bounded(8, 2);
    assert!(q.is_empty());
    q.try_enqueue(1, 1).unwrap();
    q.try_enqueue(2, 1).unwrap(); // buffer full
    q.try_enqueue(3, 1).unwrap(); // overflow
    assert_eq!(q.len(), 3);

    let mut s = Box::pin(q.dequeue());
    s.next().await.unwrap();
    s.next().await.unwrap();
    assert_eq!(q.len(), 1);
}

#[tokio::test]
async fn buffered_item_racing_a_close_is_still_delivered() {
    // The consumer is parked on the (empty) overflow tier when an item lands
    // in the priority buffer and the queue closes. The close wakes the
    // consumer with end-of-overflow — but the buffered item must still be
    // delivered before the stream ends, not silently dropped.
    use std::sync::Arc;
    let q: Arc<PriorityQueue<&str, u8>> = Arc::new(PriorityQueue::bounded(4, 4));

    let q2 = Arc::clone(&q);
    let consumer = tokio::spawn(async move {
        q2.dequeue().collect::<Vec<&str>>().await
    });
    tokio::time::sleep(Duration::from_millis(50)).await; // parked on overflow

    q.try_enqueue("late-arrival", 9).unwrap();
    q.close();

    let got = consumer.await.unwrap();
    assert_eq!(got, vec!["late-arrival"], "close must not drop buffered items");

    // And after close, BOTH tiers refuse — even with buffer room.
    assert_eq!(q.try_enqueue("after", 1), Err(QueueError::Closed));
}
