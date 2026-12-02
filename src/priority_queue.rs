//! Priority-aware queue built on [`Queue`](crate::queue::Queue).
//!
//! Salvaged from the removed media module as a general primitive: a two-tier
//! queue where a bounded priority buffer is drained highest-priority-first
//! ahead of a FIFO overflow queue.

use crate::queue::{Queue, QueueError};
use async_stream::stream;
use futures_core::Stream;
use futures_util::StreamExt;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

/// Internal heap entry. `Ord` looks only at `(priority, sequence)`, so the
/// payload type needs no ordering of its own.
struct Entry<T, P> {
    item: T,
    priority: P,
    /// Tie-break within a priority level: lower sequence (older) first.
    sequence: u64,
}

impl<T, P: Ord> PartialEq for Entry<T, P> {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority && self.sequence == other.sequence
    }
}
impl<T, P: Ord> Eq for Entry<T, P> {}
impl<T, P: Ord> PartialOrd for Entry<T, P> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl<T, P: Ord> Ord for Entry<T, P> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.priority
            .cmp(&other.priority)
            .then_with(|| Reverse(self.sequence).cmp(&Reverse(other.sequence)))
    }
}

/// A queue that serves higher-priority items first.
///
/// Two tiers: items land in a bounded in-memory priority buffer (a max-heap on
/// `P`, FIFO within equal priorities); once that buffer is full, further items
/// overflow into a bounded FIFO [`Queue`]. [`PriorityQueue::dequeue`] drains
/// the priority buffer first whenever it has items, then falls back to the
/// overflow queue.
///
/// Signatures follow the crate's async-honesty rule: only [`enqueue`]
/// (which can park on a full overflow queue) is `async`; the buffer mutex is
/// never held across an await, so everything else is sync.
///
/// [`enqueue`]: PriorityQueue::enqueue
pub struct PriorityQueue<T, P> {
    overflow: Queue<Entry<T, P>>,
    buffer: Arc<Mutex<BinaryHeap<Entry<T, P>>>>,
    buffer_size: usize,
    next_sequence: AtomicU64,
    closed: AtomicBool,
    /// Signalled whenever an item lands in the priority buffer, so a consumer
    /// parked on the (empty) overflow tier learns about it.
    buffered: Arc<tokio::sync::Notify>,
}

impl<T, P> PriorityQueue<T, P>
where
    T: Send + 'static,
    P: Ord + Send + 'static,
{
    /// A queue whose overflow tier holds `capacity` items and whose priority
    /// buffer holds `priority_buffer_size`.
    pub fn bounded(capacity: usize, priority_buffer_size: usize) -> Self {
        Self {
            overflow: Queue::bounded(capacity),
            buffer: Arc::new(Mutex::new(BinaryHeap::new())),
            buffer_size: priority_buffer_size.max(1),
            next_sequence: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            buffered: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn entry(&self, item: T, priority: P) -> Entry<T, P> {
        Entry {
            item,
            priority,
            sequence: self.next_sequence.fetch_add(1, AtomicOrdering::Relaxed),
        }
    }

    /// Add an item. Parks only when both the priority buffer and the overflow
    /// queue are full.
    pub async fn enqueue(&self, item: T, priority: P) -> Result<(), QueueError> {
        // Both tiers refuse after close. Without this check the buffer tier
        // kept accepting (close only reaches the overflow Queue), so
        // enqueue-after-close succeeded or failed depending on buffer room.
        if self.closed.load(AtomicOrdering::Acquire) {
            return Err(QueueError::Closed);
        }
        let entry = self.entry(item, priority);
        let overflow_entry = {
            let mut buffer = self.buffer.lock().unwrap();
            if buffer.len() < self.buffer_size {
                buffer.push(entry);
                drop(buffer);
                // `notify_one` stores a permit, so this is not lost if the
                // consumer is between its buffer check and its wait.
                self.buffered.notify_one();
                return Ok(());
            }
            entry
        };
        self.overflow.enqueue(overflow_entry).await
    }

    /// Add an item without ever waiting: [`QueueError::Full`] when both tiers
    /// are full.
    pub fn try_enqueue(&self, item: T, priority: P) -> Result<(), QueueError> {
        if self.closed.load(AtomicOrdering::Acquire) {
            return Err(QueueError::Closed);
        }
        let entry = self.entry(item, priority);
        let overflow_entry = {
            let mut buffer = self.buffer.lock().unwrap();
            if buffer.len() < self.buffer_size {
                buffer.push(entry);
                drop(buffer);
                // `notify_one` stores a permit, so this is not lost if the
                // consumer is between its buffer check and its wait.
                self.buffered.notify_one();
                return Ok(());
            }
            entry
        };
        self.overflow.try_enqueue(overflow_entry)
    }

    /// Stream of items, priority buffer first (highest priority, then FIFO
    /// within a priority), then the overflow queue in FIFO order. Terminates
    /// after [`close`](PriorityQueue::close) once both tiers are drained.
    pub fn dequeue(&self) -> impl Stream<Item = T> + Send + 'static {
        let buffer = Arc::clone(&self.buffer);
        let buffered = Arc::clone(&self.buffered);
        let overflow_stream = self.overflow.dequeue();
        stream! {
            let mut overflow_stream = std::pin::pin!(overflow_stream);
            let mut overflow_done = false;
            loop {
                // The priority buffer always goes first.
                let top = { buffer.lock().unwrap().pop() };
                if let Some(entry) = top {
                    yield entry.item;
                    continue;
                }
                if overflow_done {
                    break;
                }

                // Both tiers are empty. Wait for EITHER an overflow item or a
                // push into the priority buffer. Waiting on the overflow queue
                // alone left a parked consumer deaf to buffered items: they
                // sat undelivered until the buffer overflowed or the queue was
                // closed, and the overflow item that finally woke it was then
                // delivered ahead of them.
                tokio::select! {
                    biased;
                    _ = buffered.notified() => {}
                    next = overflow_stream.next() => match next {
                        // Move it into the shared heap rather than yielding it
                        // or parking it in a local: anything buffered meanwhile
                        // outranks it, and an entry held in this generator
                        // would be lost if the stream were dropped first.
                        Some(entry) => buffer.lock().unwrap().push(entry),
                        None => overflow_done = true,
                    },
                }
            }
        }
    }

    /// Stop accepting new items. Buffered and queued items still drain.
    pub fn close(&self) {
        self.closed.store(true, AtomicOrdering::Release);
        self.overflow.close();
    }

    /// Items currently held across both tiers. Sync: an atomic read plus a
    /// briefly-held lock, nothing that can park.
    pub fn len(&self) -> usize {
        let buffered = self.buffer.lock().unwrap().len();
        buffered + self.overflow.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
