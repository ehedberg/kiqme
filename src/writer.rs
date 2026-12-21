//! Bounded persistent execution queue. Replies leave only after the shared commit.
use crate::store::{Commands, Shared, Store};
use std::{
    any::Any,
    io,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

type Value = Box<dyn Any + Send>;
type Operation = Box<dyn FnOnce(&Commands<'_>) -> io::Result<Value> + Send>;
struct Work {
    bytes: usize,
    submitted: Instant,
    operation: Operation,
    reply: oneshot::Sender<io::Result<Value>>,
    _permit: OwnedSemaphorePermit,
}
pub(crate) struct Writer {
    sender: mpsc::Sender<Work>,
    budget: Arc<Semaphore>,
}
// Admission includes active requests until response delivery. Frame and
// connection limits also bound data waiting outside this queue.
pub(crate) const BUDGET: usize = 4 * 1024 * 1024;
const GROUP_BYTES: usize = 512 * 1024;
impl Writer {
    pub(crate) fn new(store: Weak<Shared>) -> Self {
        let (sender, mut receiver) = mpsc::channel::<Work>(128);
        std::thread::Builder::new()
            .name("kiqme-commit".into())
            .spawn(move || {
                let mut pending = None;
                while let Some(first) = pending.take().or_else(|| receiver.blocking_recv()) {
                    let mut bytes = first.bytes;
                    let mut batch = vec![first];
                    let deadline = Instant::now() + Duration::from_micros(100);
                    while batch.len() < 128 && bytes < GROUP_BYTES {
                        match receiver.try_recv() {
                            Ok(work) => {
                                if bytes.saturating_add(work.bytes) > GROUP_BYTES {
                                    pending = Some(work);
                                    break;
                                }
                                bytes += work.bytes;
                                batch.push(work);
                            }
                            Err(mpsc::error::TryRecvError::Empty) if Instant::now() < deadline => {
                                std::thread::yield_now();
                            }
                            Err(_) => break,
                        }
                    }
                    batch.retain(|work| !work.reply.is_closed());
                    let Some(shared) = store.upgrade() else { break };
                    let store = Store(shared);
                    // Retain every response sender until after releasing the Store,
                    // even when a failed store rejects the group before dispatch.
                    let mut replies = Vec::new();
                    let mut operations = Vec::new();
                    for work in batch {
                        store
                            .metrics()
                            .phase("writer_queue", work.submitted.elapsed());
                        replies.push((work.reply, work._permit));
                        operations.push(work.operation);
                    }
                    let result = store.with_commands(true, |commands| {
                        operations
                            .into_iter()
                            .map(|operation| operation(commands))
                            .collect::<io::Result<Vec<_>>>()
                    });
                    // Do not retain the database lock while idle or during response delivery.
                    drop(store);
                    match result {
                        Ok(values) => {
                            for ((reply, _permit), value) in replies.into_iter().zip(values) {
                                let _ = reply.send(Ok(value));
                            }
                        }
                        Err(error) => {
                            for (reply, _permit) in replies {
                                let _ = reply.send(Err(io::Error::other(error.to_string())));
                            }
                        }
                    }
                }
            })
            .expect("start persistence writer");
        Self {
            sender,
            budget: Arc::new(Semaphore::new(BUDGET)),
        }
    }
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        self.sender.max_capacity() - self.sender.capacity()
    }

    pub(crate) async fn submit<T: Send + 'static>(
        &self,
        bytes: usize,
        operation: impl FnOnce(&Commands<'_>) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let submitted = Instant::now();
        let permit = self
            .budget
            .clone()
            .acquire_many_owned(bytes.clamp(1, BUDGET) as u32)
            .await
            .map_err(io::Error::other)?;
        let (reply, receive) = oneshot::channel();
        self.sender
            .send(Work {
                bytes,
                submitted,
                operation: Box::new(move |commands| Ok(Box::new(operation(commands)?))),
                reply,
                _permit: permit,
            })
            .await
            .map_err(|_| io::Error::other("persistence writer stopped"))?;
        let value = receive.await.map_err(io::Error::other)??;
        value
            .downcast::<T>()
            .map(|value| *value)
            .map_err(|_| io::Error::other("invalid writer response"))
    }
}
