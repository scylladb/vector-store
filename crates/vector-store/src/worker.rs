/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::perf;
use async_channel::Sender;
use futures::future::BoxFuture;
use std::future::Future;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;
use std::thread::Builder;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tracing::Instrument;
use tracing::debug;
use tracing::error;
use tracing::error_span;

/// A lambda creating a future, instead of the future itself. The future has to be
/// created by the runtime which polls it.
type NewTaskFuture = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

type Task = Box<dyn FnOnce() + Send>;

fn new_task_future<Fut>(f: impl FnOnce() -> Fut + Send + 'static) -> NewTaskFuture
where
    Fut: Future<Output = ()> + Send + 'static,
{
    Box::new(move || -> BoxFuture<'static, ()> { Box::pin(f()) })
}

#[allow(clippy::enum_variant_names)]
pub(crate) enum Worker {
    SpawnNonBlocking { task: Task },
    SpawnBlocking { task: Task },
    SpawnAsync { task: NewTaskFuture },
}

pub(crate) trait WorkerExt {
    async fn spawn_non_blocking(&self, f: impl FnOnce() + Send + 'static);
    async fn spawn_blocking(&self, f: impl FnOnce() + Send + 'static);
    async fn spawn_async<Fut>(&self, f: impl FnOnce() -> Fut + Send + 'static)
    where
        Fut: Future<Output = ()> + Send + 'static;
}

impl WorkerExt for Sender<Worker> {
    #[hotpath::measure]
    async fn spawn_non_blocking(&self, f: impl FnOnce() + Send + 'static) {
        self.send(Worker::SpawnNonBlocking { task: Box::new(f) })
            .await
            .expect("WorkerExt::spawn_non_blocking: internal actor should receive request");
    }

    #[hotpath::measure]
    async fn spawn_blocking(&self, f: impl FnOnce() + Send + 'static) {
        self.send(Worker::SpawnBlocking { task: Box::new(f) })
            .await
            .expect("WorkerExt::spawn_blocking: internal actor should receive request");
    }

    #[hotpath::measure]
    async fn spawn_async<Fut>(&self, f: impl FnOnce() -> Fut + Send + 'static)
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.send(Worker::SpawnAsync {
            task: new_task_future(f),
        })
        .await
        .expect("WorkerExt::spawn_async: internal actor should receive request");
    }
}

/// Stack size of a worker thread. Tantivy handles a nested full-text query by recursion, and a
/// stack overflow aborts the process. The deepest known query that `fts_index::nesting` accepts
/// takes less than a third of this size on x86_64. The default of 2 MiB is too small for it.
const STACK_SIZE: usize = 32 * 1024 * 1024;

struct Thread {
    id: usize,
    tx: mpsc::Sender<(Task, oneshot::Sender<thread::Result<()>>)>,
}

impl Thread {
    fn new(id: usize) -> Self {
        let (tx, mut rx) = mpsc::channel::<(Task, oneshot::Sender<thread::Result<()>>)>(1);

        Builder::new()
            .name(format!("worker-{id}"))
            .stack_size(STACK_SIZE)
            .spawn(move || {
                while let Some((task, tx)) = rx.blocking_recv() {
                    let result = panic::catch_unwind(AssertUnwindSafe(task));
                    _ = tx.send(result);
                }
            })
            .expect("Worker: failed to spawn internal thread");
        Thread { id, tx }
    }

    async fn run(&self, task: Task) {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send((task, tx))
            .await
            .expect("Worker: internal thread should receive task");
        if let Ok(Err(_)) = rx.await {
            error!("worker-{id} task panicked", id = self.id);
        }
    }
}

struct IncrementGuard<'a>(&'a AtomicUsize);

impl IncrementGuard<'_> {
    fn new(counter: &AtomicUsize) -> (IncrementGuard<'_>, usize) {
        let previous = counter.fetch_add(1, Ordering::Relaxed);
        (IncrementGuard(counter), previous + 1)
    }
}

impl Drop for IncrementGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) fn new() -> Sender<Worker> {
    let (tx_worker, rx_worker) = async_channel::bounded(perf::channel_size().into());

    let non_blocking_in_flow = Arc::new(AtomicUsize::new(0));
    let workers = perf::num_workers().into();
    (0..workers).for_each(|id| {
        let thread = Thread::new(id);
        let rx_worker = rx_worker.clone();
        let non_blocking_in_flow = Arc::clone(&non_blocking_in_flow);
        tokio::spawn(perf::hotpath_async(
            async move {
                debug!("starting");
                while let Ok(msg) = rx_worker.recv().await {
                    match msg {
                        Worker::SpawnNonBlocking { task } => {
                            let (_guard, in_flow) = IncrementGuard::new(&non_blocking_in_flow);
                            if in_flow == workers {
                                thread.run(task).await;
                            } else {
                                task();
                            }
                        }

                        Worker::SpawnBlocking { task } => {
                            thread.run(task).await;
                        }

                        Worker::SpawnAsync { task } => {
                            perf::normalpath_async(task()).await;
                        }
                    }
                }

                debug!("finished");
            }
            .instrument(error_span!("worker", id)),
        ));
    });
    tx_worker
}
