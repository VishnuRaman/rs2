
//! Queue implementation for RStream
//!
//! This module provides a concurrent queue with Stream interface for dequeuing
//! and async methods for enqueuing.

use async_stream::stream;
use futures_core::Stream;
use futures_util::StreamExt;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::Mutex as SyncMutex;
use tokio::sync::{mpsc, Mutex};

/// Error types for Queue operations
#[derive(Debug, Clone, PartialEq)]
pub enum QueueError {
    /// Queue has been closed
    Closed,
    /// Queue is full (for bounded queues with try_enqueue)
    Full,
    /// Channel disconnected
    Disconnected,
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueueError::Closed => write!(f, "Queue is closed"),
            QueueError::Full => write!(f, "Queue is full"),
            QueueError::Disconnected => write!(f, "Queue channel disconnected"),
        }
    }
}

impl std::error::Error for QueueError {}

/// A Queue represents a concurrent queue with a Stream interface for dequeuing
/// and async methods for enqueuing.
///
/// # Single consumer
///
/// [`Queue::dequeue`] holds the receiver for as long as the returned stream is
/// alive. A second concurrent consumer will block until the first is dropped.
///
/// `len` and `is_empty` are tracked separately from the receiver so they never
/// contend with a parked consumer — reaching through the receiver, as an earlier
/// version did, deadlocked whenever a consumer was awaiting an item.
#[derive(Clone)]
pub enum Queue<T> {
    Bounded {
        // The sender slot is a sync mutex: no path awaits while holding it
        // (enqueue clones the sender out first), which is also what lets
        // `try_enqueue` and `close` be honest sync fns. The receiver stays an
        // async mutex — `dequeue` genuinely holds it across `recv().await`.
        sender: Arc<SyncMutex<Option<mpsc::Sender<T>>>>,
        receiver: Arc<Mutex<Option<mpsc::Receiver<T>>>>,
        capacity: usize,
        len: Arc<AtomicUsize>,
    },
    Unbounded {
        sender: Arc<SyncMutex<Option<mpsc::UnboundedSender<T>>>>,
        receiver: Arc<Mutex<Option<mpsc::UnboundedReceiver<T>>>>,
        len: Arc<AtomicUsize>,
    },
}

impl<T> Queue<T>
where
    T: Send + 'static,
{
    /// Create a new bounded queue with the given capacity
    pub fn bounded(capacity: usize) -> Self {
        let (sender, receiver) = mpsc::channel(capacity);
        Queue::Bounded {
            sender: Arc::new(SyncMutex::new(Some(sender))),
            receiver: Arc::new(Mutex::new(Some(receiver))),
            capacity,
            len: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Create a new unbounded queue
    pub fn unbounded() -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        Queue::Unbounded {
            sender: Arc::new(SyncMutex::new(Some(sender))),
            receiver: Arc::new(Mutex::new(Some(receiver))),
            len: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Enqueue an item into the queue
    pub async fn enqueue(&self, item: T) -> Result<(), QueueError> {
        match self {
            Queue::Bounded { sender, len, .. } => {
                // Clone the sender OUT of the mutex before awaiting. Awaiting
                // `send` while holding the lock meant a producer parked on a
                // full queue blocked `close()` (deadlock — shutdown needs the
                // same mutex) and `try_enqueue` (a "try" that waited). A send
                // in flight on the clone keeps the channel open past `close()`
                // just long enough to finish, which is the graceful reading.
                let sender = {
                    let guard = sender.lock().unwrap();
                    match &*guard {
                        Some(sender) => sender.clone(),
                        None => return Err(QueueError::Closed),
                    }
                };
                // Reserve the slot, count the item, THEN make it visible. Counting
                // after `send` let a consumer on another thread receive the
                // item and decrement first, wrapping the counter to usize::MAX.
                let reserved = sender.reserve().await;
                match reserved {
                    Ok(permit) => {
                        len.fetch_add(1, Ordering::Relaxed);
                        permit.send(item);
                        Ok(())
                    }
                    Err(_) => Err(QueueError::Disconnected),
                }
            }
            Queue::Unbounded { sender, len, .. } => {
                let guard = sender.lock().unwrap();
                match &*guard {
                    Some(sender) => {
                        // Count before the item becomes visible; undo if it
                        // never did.
                        len.fetch_add(1, Ordering::Relaxed);
                        match sender.send(item) {
                            Ok(_) => Ok(()),
                            Err(_) => {
                                len.fetch_sub(1, Ordering::Relaxed);
                                Err(QueueError::Disconnected)
                            }
                        }
                    }
                    None => Err(QueueError::Closed),
                }
            }
        }
    }

    /// Try to enqueue an item without blocking.
    ///
    /// A plain sync fn: "try" means it never waits, and the signature now says
    /// so. (It used to be `async` for an async mutex it no longer needs.)
    pub fn try_enqueue(&self, item: T) -> Result<(), QueueError> {
        match self {
            Queue::Bounded { sender, len, .. } => {
                let guard = sender.lock().unwrap();
                match &*guard {
                    Some(sender) => {
                        match sender.try_reserve() {
                            Ok(permit) => {
                                // Count before the item becomes visible.
                                len.fetch_add(1, Ordering::Relaxed);
                                permit.send(item);
                                Ok(())
                            }
                            Err(mpsc::error::TrySendError::Full(_)) => Err(QueueError::Full),
                            Err(mpsc::error::TrySendError::Closed(_)) => Err(QueueError::Disconnected),
                        }
                    }
                    None => Err(QueueError::Closed),
                }
            }
            Queue::Unbounded { sender, len, .. } => {
                let guard = sender.lock().unwrap();
                match &*guard {
                    Some(sender) => {
                        // Count before the item becomes visible; undo if it
                        // never did.
                        len.fetch_add(1, Ordering::Relaxed);
                        match sender.send(item) {
                            Ok(_) => Ok(()),
                            Err(_) => {
                                len.fetch_sub(1, Ordering::Relaxed);
                                Err(QueueError::Disconnected)
                            }
                        }
                    }
                    None => Err(QueueError::Closed),
                }
            }
        }
    }

    /// Get a rs2_stream for dequeuing items
    pub fn dequeue(&self) -> impl Stream<Item = T> + Send + 'static {
        match self {
            Queue::Bounded { receiver, len, .. } => {
                let receiver = Arc::clone(receiver);
                let len = Arc::clone(len);

                stream! {
                    loop {
                        let item = {
                            let mut guard = receiver.lock().await;
                            if let Some(rx) = &mut *guard {
                                rx.recv().await
                            } else {
                                None
                            }
                        };
                        
                        match item {
                            Some(item) => {
                                len.fetch_sub(1, Ordering::Relaxed);
                                yield item;
                            }
                            None => break,
                        }
                    }
                }.boxed()
            }
            Queue::Unbounded { receiver, len, .. } => {
                let receiver = Arc::clone(receiver);
                let len = Arc::clone(len);

                stream! {
                    loop {
                        let item = {
                            let mut guard = receiver.lock().await;
                            if let Some(rx) = &mut *guard {
                                rx.recv().await
                            } else {
                                None
                            }
                        };
                        
                        match item {
                            Some(item) => {
                                len.fetch_sub(1, Ordering::Relaxed);
                                yield item;
                            }
                            None => break,
                        }
                    }
                }.boxed()
            }
        }
    }

    /// Close the queue, preventing further enqueues.
    ///
    /// Sync: dropping the stored sender never suspends. Items already queued
    /// (and any enqueue in flight on a cloned sender) still drain; the
    /// `dequeue` stream then ends.
    pub fn close(&self) {
        match self {
            Queue::Bounded { sender, .. } => {
                *sender.lock().unwrap() = None;
            }
            Queue::Unbounded { sender, .. } => {
                *sender.lock().unwrap() = None;
            }
        }
    }

    /// Get the capacity of the queue (None for unbounded)
    pub fn capacity(&self) -> Option<usize> {
        match self {
            Queue::Bounded { capacity, .. } => Some(*capacity),
            Queue::Unbounded { .. } => None,
        }
    }

    /// Check if the queue is empty
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Get the current number of items in the queue
    ///
    /// Reads an atomic counter, so this never blocks — even while a consumer is
    /// parked inside `dequeue` awaiting the next item. It is a plain sync fn
    /// for the same reason: an `async fn` here promised suspension that could
    /// never happen, and kept sync contexts from calling it at all.
    pub fn len(&self) -> usize {
        match self {
            Queue::Bounded { len, .. } => len.load(Ordering::Relaxed),
            Queue::Unbounded { len, .. } => len.load(Ordering::Relaxed),
        }
    }
}

impl<T> fmt::Debug for Queue<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Queue::Bounded { capacity, .. } => {
                f.debug_struct("Queue::Bounded")
                    .field("capacity", capacity)
                    .finish()
            }
            Queue::Unbounded { .. } => {
                f.debug_struct("Queue::Unbounded").finish()
            }
        }
    }
}