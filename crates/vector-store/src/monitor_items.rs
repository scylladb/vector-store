/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::DbIndexedOperation;
use crate::DbIndexedRow;
use crate::DbIndexedValue;
use crate::IndexKey;
use crate::Metrics;
use crate::NonemptyBox;
use crate::PrimaryKey;
use crate::ShippingLabel;
use crate::Timestamp;
use crate::Timestamped;
use crate::Vector;
use crate::fts_index::FtsIndex;
use crate::fts_index::FtsIndexExt;
use crate::memory::Allocate;
use crate::memory::Memory;
use crate::memory::MemoryExt;
use crate::metrics::OP_INSERT;
use crate::metrics::OP_REMOVE;
use crate::metrics::OP_UPDATE;
use crate::pattern_index::PatternIndex;
use crate::pattern_index::PatternIndexExt;
use crate::perf;
use crate::shipping_label::Retry;
use crate::table::Operation;
use crate::table::PartitionId;
use crate::table::PrimaryId;
use crate::table::TableModify;
use crate::vs_index::VsIndexModify;
use crate::vs_index::VsIndexModifyExt;
use std::collections::HashSet;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::sync::mpsc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::mpsc::Sender;
use tokio::sync::watch;
use tokio::time;
use tracing::Instrument;
use tracing::debug;
use tracing::error;
use tracing::error_span;

pub(crate) enum IndexStatus {
    Live,
    Dead,
}

impl From<anyhow::Result<()>> for IndexStatus {
    fn from(result: anyhow::Result<()>) -> Self {
        match result {
            Ok(()) => IndexStatus::Live,
            Err(_) => IndexStatus::Dead,
        }
    }
}

impl IndexStatus {
    pub(crate) fn is_dead(&self) -> bool {
        matches!(self, IndexStatus::Dead)
    }
}

pub(crate) trait IndexDispatch {
    fn mutations_in_flow(&self) -> impl Future<Output = anyhow::Result<NonZeroUsize>> + Send;

    fn commit(&self) -> impl Future<Output = ()> + Send;

    fn add_vector(
        &self,
        _partition_id: PartitionId,
        _primary_id: PrimaryId,
        _vector: Arc<Vector>,
        _shipping_label: ShippingLabel,
    ) -> impl Future<Output = IndexStatus> + Send {
        async move {
            error!("ignoring add vector for an index that does not support it");
            IndexStatus::Live
        }
    }

    fn add_document(
        &self,
        _partition_id: PartitionId,
        _primary_id: PrimaryId,
        _document: Arc<String>,
        _shipping_label: ShippingLabel,
    ) -> impl Future<Output = IndexStatus> + Send {
        async move {
            error!("ignoring add document for an index that does not support it");
            IndexStatus::Live
        }
    }

    fn remove_value(
        &self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        shipping_label: ShippingLabel,
    ) -> impl Future<Output = IndexStatus> + Send;

    fn remove_partition(
        &self,
        partition_id: PartitionId,
    ) -> impl Future<Output = IndexStatus> + Send;
}

impl IndexDispatch for mpsc::Sender<VsIndexModify> {
    async fn mutations_in_flow(&self) -> anyhow::Result<NonZeroUsize> {
        VsIndexModifyExt::mutations_in_flow(self).await
    }

    async fn commit(&self) {}

    async fn add_vector(
        &self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        vector: Arc<Vector>,
        shipping_label: ShippingLabel,
    ) -> IndexStatus {
        VsIndexModifyExt::add_vector(self, partition_id, primary_id, vector, shipping_label)
            .await
            .into()
    }

    async fn remove_value(
        &self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        shipping_label: ShippingLabel,
    ) -> IndexStatus {
        self.remove_vector(partition_id, primary_id, shipping_label)
            .await
            .into()
    }

    async fn remove_partition(&self, partition_id: PartitionId) -> IndexStatus {
        VsIndexModifyExt::remove_partition(self, partition_id)
            .await
            .into()
    }
}

impl IndexDispatch for mpsc::Sender<FtsIndex> {
    async fn mutations_in_flow(&self) -> anyhow::Result<NonZeroUsize> {
        FtsIndexExt::mutations_in_flow(self).await
    }

    async fn commit(&self) {
        FtsIndexExt::commit(self).await;
    }

    async fn add_document(
        &self,
        _partition_id: PartitionId,
        primary_id: PrimaryId,
        document: Arc<String>,
        shipping_label: ShippingLabel,
    ) -> IndexStatus {
        FtsIndexExt::add_document(self, primary_id, document, shipping_label)
            .await
            .into()
    }

    async fn remove_value(
        &self,
        _partition_id: PartitionId,
        primary_id: PrimaryId,
        shipping_label: ShippingLabel,
    ) -> IndexStatus {
        self.remove_document(primary_id, shipping_label)
            .await
            .into()
    }

    async fn remove_partition(&self, _partition_id: PartitionId) -> IndexStatus {
        IndexStatus::Live
    }
}

impl IndexDispatch for mpsc::Sender<PatternIndex> {
    async fn mutations_in_flow(&self) -> anyhow::Result<NonZeroUsize> {
        PatternIndexExt::mutations_in_flow(self).await
    }

    async fn commit(&self) {
        PatternIndexExt::commit(self).await;
    }

    async fn add_document(
        &self,
        _partition_id: PartitionId,
        primary_id: PrimaryId,
        document: Arc<String>,
        shipping_label: ShippingLabel,
    ) -> IndexStatus {
        PatternIndexExt::add_document(self, primary_id, document, shipping_label)
            .await
            .into()
    }

    async fn remove_value(
        &self,
        _partition_id: PartitionId,
        primary_id: PrimaryId,
        shipping_label: ShippingLabel,
    ) -> IndexStatus {
        self.remove_document(primary_id, shipping_label)
            .await
            .into()
    }

    async fn remove_partition(&self, _partition_id: PartitionId) -> IndexStatus {
        IndexStatus::Live
    }
}

pub(crate) enum MonitorItems {}

/// The rows whose add an index has not applied yet. Changes of different rows run concurrently
/// in the index, so the remove of a row waits here until its add is applied, or the add could
/// run after it and survive.
struct InFlight {
    ids: HashSet<(PartitionId, PrimaryId)>,
    tx: mpsc::UnboundedSender<(PartitionId, PrimaryId)>,
    rx: mpsc::UnboundedReceiver<(PartitionId, PrimaryId)>,
}

impl InFlight {
    fn new() -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        Self {
            ids: HashSet::new(),
            tx,
            rx,
        }
    }

    fn add(
        &mut self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
    ) -> mpsc::UnboundedSender<(PartitionId, PrimaryId)> {
        self.drain();
        self.ids.insert((partition_id, primary_id));
        self.tx.clone()
    }

    fn drain(&mut self) {
        while let Ok(primary_id) = self.rx.try_recv() {
            self.ids.remove(&primary_id);
        }
    }

    async fn wait<T: IndexDispatch>(
        &mut self,
        index: &T,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        index_closed: impl Fn() -> bool,
    ) {
        while self.ids.contains(&(partition_id, primary_id)) {
            if index_closed() {
                break;
            }
            index.commit().await;
            const TIMEOUT_PROCESSING: Duration = Duration::from_millis(1);
            match time::timeout(TIMEOUT_PROCESSING, self.rx.recv()).await {
                Ok(None) => break,
                Ok(Some(applied)) => {
                    self.ids.remove(&applied);
                }
                Err(_) => {}
            }
        }
    }
}

struct ReserveRetry {
    semaphore: Arc<Semaphore>,
    tx: mpsc::UnboundedSender<ShippingLabel>,
}

impl ReserveRetry {
    fn new(size: NonZeroUsize) -> (mpsc::UnboundedReceiver<ShippingLabel>, Self) {
        let (tx, rx) = mpsc::unbounded_channel();
        let semaphore = Arc::new(Semaphore::new(size.get()));
        (rx, Self { semaphore, tx })
    }

    async fn reserve(&self, index_closed: impl Fn() -> bool) -> Option<Retry> {
        loop {
            if index_closed() {
                return None;
            }
            const TIMEOUT_PROCESSING: Duration = Duration::from_millis(100);
            match time::timeout(
                TIMEOUT_PROCESSING,
                Arc::clone(&self.semaphore).acquire_owned(),
            )
            .await
            {
                Ok(Ok(permit)) => return Some(Retry::new(permit, self.tx.downgrade())),
                Ok(Err(_)) => return None,
                Err(_) => {}
            }
        }
    }
}

struct MemoryAllocate {
    allocate: AtomicBool,
    rx: watch::Receiver<Allocate>,
}

impl MemoryAllocate {
    async fn new(memory: mpsc::Sender<Memory>) -> Self {
        Self {
            allocate: AtomicBool::new(true),
            rx: memory.subscribe_allocate().await,
        }
    }

    fn cannot(&self) -> bool {
        let allocate = *self.rx.borrow();
        if allocate == Allocate::Cannot {
            if self.allocate.swap(false, Ordering::Relaxed) {
                error!("Unable to process: not enough memory to reserve more space");
            }
            return true;
        }
        self.allocate.store(true, Ordering::Relaxed);
        false
    }
}

pub(crate) async fn new<T>(
    key: IndexKey,
    table: Arc<RwLock<impl TableModify + Send + Sync + 'static>>,
    mut db_rows: Receiver<(DbIndexedRow, ShippingLabel)>,
    index: mpsc::Sender<T>,
    memory: mpsc::Sender<Memory>,
    metrics: Arc<Metrics>,
) -> anyhow::Result<Sender<MonitorItems>>
where
    T: Send + 'static,
    mpsc::Sender<T>: IndexDispatch,
{
    const SLEEP_DURATION: Duration = Duration::from_millis(100);
    let (mut rx_retry, reserve_retry) = ReserveRetry::new(index.mutations_in_flow().await?);
    let memory_allocate = Arc::new(MemoryAllocate::new(memory).await);
    tokio::spawn({
        let memory_allocate = Arc::clone(&memory_allocate);
        let index = index.clone();
        async move {
            'receive: while let Some(shipping_label) = rx_retry.recv().await {
                while memory_allocate.cannot() {
                    time::sleep(SLEEP_DURATION).await;
                    if rx_retry.is_closed() {
                        shipping_label.commit();
                        break 'receive;
                    }
                }
                if process_label(shipping_label, &index).await.is_dead() {
                    error!("Index disappeared while processing a retry");
                    break;
                }
            }
        }
        .instrument(error_span!("monitor_items_retry", "{key}"))
    });

    let (tx, mut rx) = mpsc::channel(perf::channel_size().into());
    let key_for_span = key.clone();
    // Taken here, before the engine adds the index, so that a deletion of the index, which removes
    // its flag, comes after. Each guard handed to the index carries a copy, and this one marks the
    // index once more when the task ends.
    let dirty = metrics.dirty_flag(&key);

    tokio::spawn(perf::hotpath_async(
        async move {
            debug!("starting");
            let mut in_flight = InFlight::new();

            'receive: while !rx.is_closed() {
                tokio::select! {
                    db_row = db_rows.recv() => {
                        let Some((db_row, shipping_label)) = db_row else {
                            break;
                        };
                        let index_closed = || rx.is_closed() || db_rows.is_closed();
                        while memory_allocate.cannot() {
                            time::sleep(SLEEP_DURATION).await;
                            if index_closed() {
                                break 'receive;
                            }
                        }
                        // The index drops the guard once it has applied the change: only then may a
                        // refresh of the gauges count it.
                        let shipping_label = shipping_label.marking(dirty.clone());
                        let primary_key = db_row.primary_key;
                        let operations = match db_row.operation {
                            DbIndexedOperation::Upsert(values) => upsert(&table, primary_key, values, &key),
                            DbIndexedOperation::Delete(timestamp) => delete(&table, primary_key, timestamp, &key),
                        };
                        if operations.is_empty() {
                            shipping_label.commit();
                        } else {
                            if process_operations(operations, &index, &mut in_flight, index_closed, shipping_label, &reserve_retry, &metrics, &key).await.is_dead() {
                                error!("Index disappeared while processing a row");
                                break;
                            }
                        }
                    }

                    _ = rx.recv() => { }
                }
            }

            debug!("finished");
        }
        .instrument(error_span!("monitor_items", "{key_for_span}")),
    ));
    Ok(tx)
}

fn upsert(
    table: &Arc<RwLock<impl TableModify>>,
    primary_key: PrimaryKey,
    values: NonemptyBox<Timestamped<DbIndexedValue>>,
    index_key: &IndexKey,
) -> Vec<Operation> {
    table
        .write()
        .unwrap()
        .upsert(index_key, primary_key, values)
        .inspect_err(|err| {
            error!("failed to upsert values to a table: {err}");
        })
        .unwrap_or_default()
}

fn delete(
    table: &Arc<RwLock<impl TableModify>>,
    primary_key: PrimaryKey,
    timestamp: Timestamp,
    index_key: &IndexKey,
) -> Vec<Operation> {
    table
        .write()
        .unwrap()
        .delete(index_key, primary_key, timestamp)
        .inspect_err(|err| {
            error!("failed to delete row from a table: {err}");
        })
        .unwrap_or_default()
}

#[allow(clippy::too_many_arguments)]
async fn process_operations<I: IndexDispatch>(
    operations: Vec<Operation>,
    index: &I,
    in_flight: &mut InFlight,
    index_closed: impl Fn() -> bool,
    mut shipping_label: ShippingLabel,
    reserve_retry: &ReserveRetry,
    metrics: &Metrics,
    index_key: &IndexKey,
) -> IndexStatus {
    for operation in operations.into_iter() {
        match operation {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update,
            } => {
                let op_label = if is_update { OP_UPDATE } else { OP_INSERT };

                let Some(retry) = reserve_retry.reserve(&index_closed).await else {
                    return IndexStatus::Dead;
                };
                let vector = Arc::new(vector);
                let Some(shipping_label) = shipping_label
                    .take()
                    .add_vector(
                        partition_id,
                        primary_id,
                        Arc::clone(&vector),
                        retry,
                        in_flight.add(partition_id, primary_id),
                    )
                    .await
                else {
                    return IndexStatus::Dead;
                };

                if index
                    .add_vector(partition_id, primary_id, vector, shipping_label)
                    .await
                    .is_dead()
                {
                    return IndexStatus::Dead;
                }
                metrics
                    .modified
                    .with_label_values(&[
                        index_key.keyspace().as_ref(),
                        index_key.index().as_ref(),
                        op_label,
                    ])
                    .inc();
            }
            Operation::AddDocument {
                primary_id,
                partition_id,
                document,
                is_update,
            } => {
                let op_label = if is_update { OP_UPDATE } else { OP_INSERT };

                let Some(retry) = reserve_retry.reserve(&index_closed).await else {
                    return IndexStatus::Dead;
                };
                let document = Arc::new(document);
                let Some(shipping_label) = shipping_label
                    .take()
                    .add_document(
                        partition_id,
                        primary_id,
                        Arc::clone(&document),
                        retry,
                        in_flight.add(partition_id, primary_id),
                    )
                    .await
                else {
                    return IndexStatus::Dead;
                };

                if index
                    .add_document(partition_id, primary_id, document, shipping_label)
                    .await
                    .is_dead()
                {
                    return IndexStatus::Dead;
                }
                metrics
                    .modified
                    .with_label_values(&[
                        index_key.keyspace().as_ref(),
                        index_key.index().as_ref(),
                        op_label,
                    ])
                    .inc();
            }
            Operation::RemoveBeforeAddValue {
                primary_id,
                partition_id,
            } => {
                in_flight
                    .wait(index, partition_id, primary_id, &index_closed)
                    .await;

                let Some(retry) = reserve_retry.reserve(&index_closed).await else {
                    return IndexStatus::Dead;
                };

                // The index applies the removal apart from the add, which may go to another
                // partition, so the removal marks the index too.
                let Some(shipping_label) = shipping_label
                    .marker()
                    .remove_value(partition_id, primary_id, retry)
                    .await
                else {
                    return IndexStatus::Dead;
                };
                if index
                    .remove_value(partition_id, primary_id, shipping_label)
                    .await
                    .is_dead()
                {
                    return IndexStatus::Dead;
                }
            }
            Operation::RemoveValue {
                primary_id,
                partition_id,
            } => {
                in_flight
                    .wait(index, partition_id, primary_id, &index_closed)
                    .await;

                let Some(retry) = reserve_retry.reserve(&index_closed).await else {
                    return IndexStatus::Dead;
                };

                let Some(shipping_label) = shipping_label
                    .take()
                    .remove_value(partition_id, primary_id, retry)
                    .await
                else {
                    return IndexStatus::Dead;
                };
                if index
                    .remove_value(partition_id, primary_id, shipping_label)
                    .await
                    .is_dead()
                {
                    return IndexStatus::Dead;
                }
                metrics
                    .modified
                    .with_label_values(&[
                        index_key.keyspace().as_ref(),
                        index_key.index().as_ref(),
                        OP_REMOVE,
                    ])
                    .inc();
            }
            Operation::RemovePartition { partition_id } => {
                if index.remove_partition(partition_id).await.is_dead() {
                    return IndexStatus::Dead;
                }
            }
        }
    }

    IndexStatus::Live
}

async fn process_label<I: IndexDispatch>(shipping_label: ShippingLabel, index: &I) -> IndexStatus {
    if let Some((partition_id, primary_id, vector)) = shipping_label.as_add_vector() {
        index
            .add_vector(partition_id, primary_id, vector, shipping_label)
            .await
    } else if let Some((partition_id, primary_id, document)) = shipping_label.as_add_document() {
        index
            .add_document(partition_id, primary_id, document, shipping_label)
            .await
    } else if let Some((partition_id, primary_id)) = shipping_label.as_remove_value() {
        index
            .remove_value(partition_id, primary_id, shipping_label)
            .await
    } else {
        debug!("retry for unknown type: {shipping_label:?}");
        shipping_label.commit();
        IndexStatus::Live
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DbIndexedOperation;
    use crate::DbIndexedValue;
    use crate::NonemptyBox;
    use crate::Timestamp;
    use crate::Timestamped;
    use crate::metrics::Metrics;
    use crate::shipping_label::tests::mock_retry;
    use crate::table::MockTableModify;
    use crate::vs_index::VsIndexModify;
    use anyhow::anyhow;
    use mockall::predicate::*;
    use scylla::value::CqlValue;
    use std::time::Duration;

    // prometheus counter returns f64, so we need to compare with f64 values
    fn assert_modified_metric_counts(metrics: &Metrics, insert: f64, update: f64, remove: f64) {
        assert_eq!(
            metrics
                .modified
                .with_label_values(&["vector", "store", OP_INSERT])
                .get(),
            insert,
        );
        assert_eq!(
            metrics
                .modified
                .with_label_values(&["vector", "store", OP_UPDATE])
                .get(),
            update,
        );
        assert_eq!(
            metrics
                .modified
                .with_label_values(&["vector", "store", OP_REMOVE])
                .get(),
            remove,
        );
    }

    fn indexing_lag_sample_count(metrics: &Metrics) -> u64 {
        metrics
            .indexing_lag
            .with_label_values(&["vector", "store"])
            .get_sample_count()
    }

    /// Checks that dropping `shipping_label`, the guard of a change the index got, marks `index_key`
    /// dirty. Called once the monitor has ended, so that no other guard marks the index meanwhile.
    fn assert_marks_when_dropped(
        metrics: &Metrics,
        index_key: &IndexKey,
        shipping_label: ShippingLabel,
    ) {
        metrics.take_dirty_indexes();
        drop(shipping_label);
        let dirty: Vec<_> = metrics
            .take_dirty_indexes()
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        assert_eq!(dirty, std::slice::from_ref(index_key));
    }

    fn memory_can_allocate() -> mpsc::Sender<Memory> {
        let (_, allocate_rx) = watch::channel(Allocate::Can);
        let (tx_memory, mut rx_memory) = mpsc::channel(1);
        tokio::spawn(async move {
            let Memory::SubscribeAllocate { tx } = rx_memory.recv().await.unwrap();
            _ = tx.send(allocate_rx);
        });
        tx_memory
    }

    #[tokio::test]
    async fn do_nothing_on_error() {
        let (tx_db_rows, rx_db_rows) = mpsc::channel(10);
        let (tx_index, mut rx_index) = mpsc::channel::<VsIndexModify>(10);
        let tx_memory = memory_can_allocate();
        let metrics: Arc<Metrics> = Arc::new(Metrics::new());
        let table = Arc::new(RwLock::new(MockTableModify::new()));
        let index_key = IndexKey::new(&"vector".to_string().into(), &"store".to_string().into());

        let task_actor = tokio::spawn(new(
            index_key.clone(),
            Arc::clone(&table),
            rx_db_rows,
            tx_index,
            tx_memory,
            metrics,
        ));

        let Some(VsIndexModify::MutationsInFlow { tx }) = rx_index.recv().await else {
            unreachable!();
        };
        tx.send(Ok(NonZeroUsize::new(10).unwrap())).unwrap();

        let _actor = task_actor.await.unwrap().unwrap();

        let primary_key: PrimaryKey = [CqlValue::Int(1)].into();
        let values = NonemptyBox::new([Timestamped::new(
            Timestamp::from_millis(10),
            Some(DbIndexedValue::Vector(vec![1.].into())),
        )])
        .unwrap();
        table
            .write()
            .unwrap()
            .expect_upsert()
            .with(eq(index_key), eq(primary_key.clone()), eq(values.clone()))
            .once()
            .returning(|_, _, _| Err(anyhow!("some error")));
        tx_db_rows
            .send((
                DbIndexedRow {
                    primary_key,
                    operation: DbIndexedOperation::Upsert(values),
                },
                ShippingLabel::empty(),
            ))
            .await
            .unwrap();

        drop(tx_db_rows);
        assert!(rx_index.recv().await.is_none());
    }

    #[tokio::test]
    async fn add_vector_with_progress() {
        let (tx_db_rows, rx_db_rows) = mpsc::channel(10);
        let (tx_index, mut rx_index) = mpsc::channel::<VsIndexModify>(10);
        let tx_memory = memory_can_allocate();
        let metrics: Arc<Metrics> = Arc::new(Metrics::new());
        let table = Arc::new(RwLock::new(MockTableModify::new()));
        let index_key = IndexKey::new(&"vector".to_string().into(), &"store".to_string().into());

        let task_actor = tokio::spawn(new(
            index_key.clone(),
            Arc::clone(&table),
            rx_db_rows,
            tx_index,
            tx_memory,
            Arc::clone(&metrics),
        ));

        let Some(VsIndexModify::MutationsInFlow { tx }) = rx_index.recv().await else {
            unreachable!();
        };
        tx.send(Ok(NonZeroUsize::new(10).unwrap())).unwrap();

        let _actor = task_actor.await.unwrap().unwrap();

        let primary_key: PrimaryKey = [CqlValue::Int(1)].into();
        let values = NonemptyBox::new([Timestamped::new(
            Timestamp::from_millis(10),
            Some(DbIndexedValue::Vector(vec![1.].into())),
        )])
        .unwrap();
        let (tx_progress, _rx_progress) = mpsc::channel(1);
        table
            .write()
            .unwrap()
            .expect_upsert()
            .with(
                eq(index_key.clone()),
                eq(primary_key.clone()),
                eq(values.clone()),
            )
            .once()
            .returning(|_, _, _| {
                Ok(vec![Operation::AddVector {
                    primary_id: 2.into(),
                    partition_id: 3.into(),
                    vector: vec![4.].into(),
                    is_update: false,
                }])
            });
        let timestamp = values.first().timestamp();
        tx_db_rows
            .send((
                DbIndexedRow {
                    primary_key: primary_key.clone(),
                    operation: DbIndexedOperation::Upsert(values),
                },
                ShippingLabel::fullscan(primary_key, timestamp, mock_retry().await, tx_progress),
            ))
            .await
            .unwrap();
        let VsIndexModify::AddVector {
            primary_id,
            partition_id,
            embedding,
            shipping_label,
        } = rx_index.recv().await.unwrap()
        else {
            unreachable!();
        };
        assert_eq!(primary_id, 2.into());
        assert_eq!(partition_id, 3.into());
        assert_eq!(embedding.as_ref(), &vec![4.].into());
        assert!(shipping_label.is_add_vector());

        drop(tx_db_rows);
        assert!(rx_index.recv().await.is_none());
        assert_marks_when_dropped(&metrics, &index_key, shipping_label);
        assert_modified_metric_counts(&metrics, 1., 0., 0.);
        assert_eq!(
            indexing_lag_sample_count(&metrics),
            0,
            "full-scan rows must not record indexing lag"
        );
    }

    #[tokio::test]
    async fn add_vector_with_cdc_progress() {
        let (tx_db_rows, rx_db_rows) = mpsc::channel(10);
        let (tx_index, mut rx_index) = mpsc::channel::<VsIndexModify>(10);
        let tx_memory = memory_can_allocate();
        let metrics: Arc<Metrics> = Arc::new(Metrics::new());
        let table = Arc::new(RwLock::new(MockTableModify::new()));
        let index_key = IndexKey::new(&"vector".to_string().into(), &"store".to_string().into());

        let task_actor = tokio::spawn(new(
            index_key.clone(),
            Arc::clone(&table),
            rx_db_rows,
            tx_index,
            tx_memory,
            Arc::clone(&metrics),
        ));

        let Some(VsIndexModify::MutationsInFlow { tx }) = rx_index.recv().await else {
            unreachable!();
        };
        tx.send(Ok(NonZeroUsize::new(10).unwrap())).unwrap();

        let _actor = task_actor.await.unwrap().unwrap();

        let primary_key: PrimaryKey = [CqlValue::Int(1)].into();
        let values = NonemptyBox::new([Timestamped::new(
            Timestamp::from_millis(10),
            Some(DbIndexedValue::Vector(vec![1.].into())),
        )])
        .unwrap();
        table
            .write()
            .unwrap()
            .expect_upsert()
            .with(eq(index_key), eq(primary_key.clone()), eq(values.clone()))
            .once()
            .returning(|_, _, _| {
                Ok(vec![Operation::AddVector {
                    primary_id: 2.into(),
                    partition_id: 3.into(),
                    vector: vec![4.].into(),
                    is_update: false,
                }])
            });
        tx_db_rows
            .send((
                DbIndexedRow {
                    primary_key: primary_key.clone(),
                    operation: DbIndexedOperation::Upsert(values),
                },
                ShippingLabel::cdc(
                    primary_key,
                    mock_retry().await,
                    metrics.indexing_lag.with_label_values(&["vector", "store"]),
                    Timestamp::now(),
                ),
            ))
            .await
            .unwrap();
        let Some(VsIndexModify::AddVector {
            partition_id,
            primary_id,
            embedding,
            shipping_label,
        }) = rx_index.recv().await
        else {
            unreachable!();
        };
        assert_eq!(primary_id, 2.into());
        assert_eq!(partition_id, 3.into());
        assert_eq!(embedding.as_ref(), &vec![4.].into());
        shipping_label.commit();

        drop(tx_db_rows);
        assert!(rx_index.recv().await.is_none());
        assert_modified_metric_counts(&metrics, 1., 0., 0.);
        assert_eq!(
            indexing_lag_sample_count(&metrics),
            1,
            "CDC rows must record indexing lag"
        );
    }

    #[tokio::test]
    async fn update_vector() {
        let (tx_db_rows, rx_db_rows) = mpsc::channel(10);
        let (tx_index, mut rx_index) = mpsc::channel::<VsIndexModify>(10);
        let tx_memory = memory_can_allocate();
        let metrics: Arc<Metrics> = Arc::new(Metrics::new());
        let table = Arc::new(RwLock::new(MockTableModify::new()));
        let index_key = IndexKey::new(&"vector".to_string().into(), &"store".to_string().into());

        let task_actor = tokio::spawn(new(
            index_key.clone(),
            Arc::clone(&table),
            rx_db_rows,
            tx_index,
            tx_memory,
            Arc::clone(&metrics),
        ));

        let Some(VsIndexModify::MutationsInFlow { tx }) = rx_index.recv().await else {
            unreachable!();
        };
        tx.send(Ok(NonZeroUsize::new(10).unwrap())).unwrap();

        let _actor = task_actor.await.unwrap().unwrap();

        let primary_key: PrimaryKey = [CqlValue::Int(1)].into();
        let values = NonemptyBox::new([Timestamped::new(
            Timestamp::from_millis(10),
            Some(DbIndexedValue::Vector(vec![1.].into())),
        )])
        .unwrap();
        table
            .write()
            .unwrap()
            .expect_upsert()
            .with(
                eq(index_key.clone()),
                eq(primary_key.clone()),
                eq(values.clone()),
            )
            .once()
            .returning(|_, _, _| {
                Ok(vec![
                    Operation::RemoveBeforeAddValue {
                        primary_id: 2.into(),
                        partition_id: 3.into(),
                    },
                    Operation::AddVector {
                        primary_id: 3.into(),
                        partition_id: 3.into(),
                        vector: vec![4.].into(),
                        is_update: true,
                    },
                ])
            });
        tx_db_rows
            .send((
                DbIndexedRow {
                    primary_key,
                    operation: DbIndexedOperation::Upsert(values),
                },
                ShippingLabel::empty(),
            ))
            .await
            .unwrap();

        let Some(VsIndexModify::RemoveVector {
            partition_id,
            primary_id,
            shipping_label,
        }) = rx_index.recv().await
        else {
            unreachable!();
        };
        assert!(shipping_label.is_remove_value());
        assert_eq!(primary_id, 2.into());
        assert_eq!(partition_id, 3.into());
        let removal = shipping_label;

        let Some(VsIndexModify::AddVector {
            partition_id,
            primary_id,
            embedding,
            shipping_label,
        }) = rx_index.recv().await
        else {
            unreachable!();
        };
        assert_eq!(primary_id, 3.into());
        assert_eq!(partition_id, 3.into());
        assert_eq!(embedding.as_ref(), &vec![4.].into());

        drop(tx_db_rows);
        assert!(rx_index.recv().await.is_none());
        // The index applies the removal apart from the add, so both mark it.
        assert_marks_when_dropped(&metrics, &index_key, removal);
        assert_marks_when_dropped(&metrics, &index_key, shipping_label);
        assert_modified_metric_counts(&metrics, 0., 1., 0.);
    }

    #[tokio::test]
    async fn remove_waits_for_add_of_same_row() {
        let (tx_db_rows, rx_db_rows) = mpsc::channel(10);
        let (tx_index, mut rx_index) = mpsc::channel::<VsIndexModify>(10);
        let tx_memory = memory_can_allocate();
        let table = Arc::new(RwLock::new(MockTableModify::new()));
        let index_key = IndexKey::new(&"vector".to_string().into(), &"store".to_string().into());

        let task_actor = tokio::spawn(new(
            index_key.clone(),
            Arc::clone(&table),
            rx_db_rows,
            tx_index,
            tx_memory,
            Arc::new(Metrics::new()),
        ));

        let Some(VsIndexModify::MutationsInFlow { tx }) = rx_index.recv().await else {
            unreachable!();
        };
        tx.send(Ok(NonZeroUsize::new(10).unwrap())).unwrap();

        let _actor = task_actor.await.unwrap().unwrap();

        table
            .write()
            .unwrap()
            .expect_upsert()
            .once()
            .returning(|_, _, _| {
                Ok(vec![Operation::AddVector {
                    primary_id: 2.into(),
                    partition_id: 3.into(),
                    vector: vec![4.].into(),
                    is_update: false,
                }])
            });
        table
            .write()
            .unwrap()
            .expect_delete()
            .once()
            .returning(|_, _, _| {
                Ok(vec![Operation::RemoveValue {
                    primary_id: 2.into(),
                    partition_id: 3.into(),
                }])
            });
        let values =
            NonemptyBox::new([Timestamped::new(Timestamp::from_millis(10), None)]).unwrap();
        for operation in [
            DbIndexedOperation::Upsert(values),
            DbIndexedOperation::Delete(Timestamp::from_millis(20)),
        ] {
            let row = DbIndexedRow {
                primary_key: [CqlValue::Int(1)].into(),
                operation,
            };
            tx_db_rows
                .send((row, ShippingLabel::empty()))
                .await
                .unwrap();
        }

        let Some(VsIndexModify::AddVector { shipping_label, .. }) = rx_index.recv().await else {
            unreachable!();
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx_index.recv())
                .await
                .is_err(),
            "the remove must wait until its add is applied"
        );

        shipping_label.commit();
        let Some(VsIndexModify::RemoveVector { primary_id, .. }) = rx_index.recv().await else {
            unreachable!();
        };
        assert_eq!(primary_id, 2.into());
    }

    #[tokio::test]
    async fn insert_and_update_in_single_batch() {
        let (tx_db_rows, rx_db_rows) = mpsc::channel(10);
        let (tx_index, mut rx_index) = mpsc::channel::<VsIndexModify>(10);
        let tx_memory = memory_can_allocate();
        let metrics: Arc<Metrics> = Arc::new(Metrics::new());
        let table = Arc::new(RwLock::new(MockTableModify::new()));
        let index_key = IndexKey::new(&"vector".to_string().into(), &"store".to_string().into());

        let task_actor = tokio::spawn(new(
            index_key.clone(),
            Arc::clone(&table),
            rx_db_rows,
            tx_index,
            tx_memory,
            Arc::clone(&metrics),
        ));

        let Some(VsIndexModify::MutationsInFlow { tx }) = rx_index.recv().await else {
            unreachable!();
        };
        tx.send(Ok(NonZeroUsize::new(10).unwrap())).unwrap();

        let _actor = task_actor.await.unwrap().unwrap();

        let primary_key: PrimaryKey = [CqlValue::Int(1)].into();
        let values = NonemptyBox::new([Timestamped::new(
            Timestamp::from_millis(10),
            Some(DbIndexedValue::Vector(vec![1.].into())),
        )])
        .unwrap();
        table
            .write()
            .unwrap()
            .expect_upsert()
            .with(
                eq(index_key.clone()),
                eq(primary_key.clone()),
                eq(values.clone()),
            )
            .once()
            .returning(|_, _, _| {
                Ok(vec![
                    // Plain insert
                    Operation::AddVector {
                        primary_id: 1.into(),
                        partition_id: 2.into(),
                        vector: vec![10.].into(),
                        is_update: false,
                    },
                    // Update (remove + add)
                    Operation::RemoveBeforeAddValue {
                        primary_id: 3.into(),
                        partition_id: 4.into(),
                    },
                    Operation::AddVector {
                        primary_id: 5.into(),
                        partition_id: 4.into(),
                        vector: vec![20.].into(),
                        is_update: true,
                    },
                ])
            });
        tx_db_rows
            .send((
                DbIndexedRow {
                    primary_key,
                    operation: DbIndexedOperation::Upsert(values),
                },
                ShippingLabel::empty(),
            ))
            .await
            .unwrap();

        // First: plain insert
        let Some(VsIndexModify::AddVector {
            partition_id,
            primary_id,
            embedding,
            shipping_label,
        }) = rx_index.recv().await
        else {
            unreachable!();
        };
        assert_eq!(primary_id, 1.into());
        assert_eq!(partition_id, 2.into());
        assert_eq!(embedding.as_ref(), &vec![10.].into());
        let insert = shipping_label;

        // Second: remove half of the update
        let Some(VsIndexModify::RemoveVector {
            partition_id,
            primary_id,
            shipping_label,
        }) = rx_index.recv().await
        else {
            unreachable!();
        };
        assert!(shipping_label.is_remove_value());
        assert_eq!(primary_id, 3.into());
        assert_eq!(partition_id, 4.into());
        let removal = shipping_label;

        // Third: add half of the update
        let Some(VsIndexModify::AddVector {
            partition_id,
            primary_id,
            embedding,
            shipping_label,
        }) = rx_index.recv().await
        else {
            unreachable!();
        };
        assert!(shipping_label.is_add_vector());
        assert_eq!(primary_id, 5.into());
        assert_eq!(partition_id, 4.into());
        assert_eq!(embedding.as_ref(), &vec![20.].into());

        drop(tx_db_rows);
        assert!(rx_index.recv().await.is_none());
        // Each change of the row marks the index once applied, not only the first one.
        for applied in [insert, removal, shipping_label] {
            assert_marks_when_dropped(&metrics, &index_key, applied);
        }
        assert_modified_metric_counts(&metrics, 1., 1., 0.);
    }

    #[tokio::test]
    async fn remove_vector_with_none_value() {
        let (tx_db_rows, rx_db_rows) = mpsc::channel(10);
        let (tx_index, mut rx_index) = mpsc::channel::<VsIndexModify>(10);
        let tx_memory = memory_can_allocate();
        let metrics: Arc<Metrics> = Arc::new(Metrics::new());
        let table = Arc::new(RwLock::new(MockTableModify::new()));
        let index_key = IndexKey::new(&"vector".to_string().into(), &"store".to_string().into());

        let task_actor = tokio::spawn(new(
            index_key.clone(),
            Arc::clone(&table),
            rx_db_rows,
            tx_index,
            tx_memory,
            Arc::clone(&metrics),
        ));

        let Some(VsIndexModify::MutationsInFlow { tx }) = rx_index.recv().await else {
            unreachable!();
        };
        tx.send(Ok(NonZeroUsize::new(10).unwrap())).unwrap();

        let _actor = task_actor.await.unwrap().unwrap();

        let primary_key: PrimaryKey = [CqlValue::Int(1)].into();
        let values =
            NonemptyBox::new([Timestamped::new(Timestamp::from_millis(10), None)]).unwrap();
        table
            .write()
            .unwrap()
            .expect_upsert()
            .with(eq(index_key), eq(primary_key.clone()), eq(values.clone()))
            .once()
            .returning(|_, _, _| {
                Ok(vec![Operation::RemoveValue {
                    primary_id: 5.into(),
                    partition_id: 6.into(),
                }])
            });
        tx_db_rows
            .send((
                DbIndexedRow {
                    primary_key,
                    operation: DbIndexedOperation::Upsert(values),
                },
                ShippingLabel::empty(),
            ))
            .await
            .unwrap();

        let Some(VsIndexModify::RemoveVector {
            partition_id,
            primary_id,
            shipping_label,
        }) = rx_index.recv().await
        else {
            unreachable!();
        };
        assert_eq!(primary_id, 5.into());
        assert_eq!(partition_id, 6.into());
        shipping_label.commit();

        drop(tx_db_rows);
        assert!(rx_index.recv().await.is_none());
        assert_modified_metric_counts(&metrics, 0., 0., 1.);
    }

    #[tokio::test]
    async fn remove_vector_with_delete() {
        let (tx_db_rows, rx_db_rows) = mpsc::channel(10);
        let (tx_index, mut rx_index) = mpsc::channel::<VsIndexModify>(10);
        let tx_memory = memory_can_allocate();
        let metrics: Arc<Metrics> = Arc::new(Metrics::new());
        let table = Arc::new(RwLock::new(MockTableModify::new()));
        let index_key = IndexKey::new(&"vector".to_string().into(), &"store".to_string().into());

        let task_actor = tokio::spawn(new(
            index_key.clone(),
            Arc::clone(&table),
            rx_db_rows,
            tx_index,
            tx_memory,
            Arc::clone(&metrics),
        ));

        let Some(VsIndexModify::MutationsInFlow { tx }) = rx_index.recv().await else {
            unreachable!();
        };
        tx.send(Ok(NonZeroUsize::new(10).unwrap())).unwrap();

        let _actor = task_actor.await.unwrap().unwrap();

        let primary_key: PrimaryKey = [CqlValue::Int(1)].into();
        table
            .write()
            .unwrap()
            .expect_delete()
            .with(
                eq(index_key),
                eq(primary_key.clone()),
                eq(Timestamp::from_millis(10)),
            )
            .once()
            .returning(|_, _, _| {
                Ok(vec![Operation::RemoveValue {
                    primary_id: 5.into(),
                    partition_id: 6.into(),
                }])
            });
        tx_db_rows
            .send((
                DbIndexedRow {
                    primary_key,
                    operation: DbIndexedOperation::Delete(Timestamp::from_millis(10)),
                },
                ShippingLabel::empty(),
            ))
            .await
            .unwrap();

        let Some(VsIndexModify::RemoveVector {
            partition_id,
            primary_id,
            shipping_label,
        }) = rx_index.recv().await
        else {
            unreachable!();
        };
        assert_eq!(primary_id, 5.into());
        assert_eq!(partition_id, 6.into());

        shipping_label.commit();
        drop(tx_db_rows);
        assert!(rx_index.recv().await.is_none());
        assert_modified_metric_counts(&metrics, 0., 0., 1.);
    }

    #[tokio::test]
    async fn remove_partition() {
        let (tx_db_rows, rx_db_rows) = mpsc::channel(10);
        let (tx_index, mut rx_index) = mpsc::channel::<VsIndexModify>(10);
        let tx_memory = memory_can_allocate();
        let metrics: Arc<Metrics> = Arc::new(Metrics::new());
        let table = Arc::new(RwLock::new(MockTableModify::new()));
        let index_key = IndexKey::new(&"vector".to_string().into(), &"store".to_string().into());

        let task_actor = tokio::spawn(new(
            index_key.clone(),
            Arc::clone(&table),
            rx_db_rows,
            tx_index,
            tx_memory,
            Arc::clone(&metrics),
        ));

        let Some(VsIndexModify::MutationsInFlow { tx }) = rx_index.recv().await else {
            unreachable!();
        };
        tx.send(Ok(NonZeroUsize::new(10).unwrap())).unwrap();

        let _actor = task_actor.await.unwrap().unwrap();

        let primary_key: PrimaryKey = [CqlValue::Int(1)].into();
        let values = NonemptyBox::new([Timestamped::<DbIndexedValue>::new(
            Timestamp::from_millis(10),
            None,
        )])
        .unwrap();
        table
            .write()
            .unwrap()
            .expect_upsert()
            .with(eq(index_key), eq(primary_key.clone()), eq(values.clone()))
            .once()
            .returning(|_, _, _| {
                Ok(vec![Operation::RemovePartition {
                    partition_id: 6.into(),
                }])
            });
        tx_db_rows
            .send((
                DbIndexedRow {
                    primary_key,
                    operation: DbIndexedOperation::Upsert(values),
                },
                ShippingLabel::empty(),
            ))
            .await
            .unwrap();

        let Some(VsIndexModify::RemovePartition { partition_id }) = rx_index.recv().await else {
            unreachable!();
        };
        assert_eq!(partition_id, 6.into());

        drop(tx_db_rows);
        assert!(rx_index.recv().await.is_none());
        assert_modified_metric_counts(&metrics, 0., 0., 0.);
    }
}
