/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::PartitionId;
use crate::PrimaryId;
use crate::PrimaryKey;
use crate::Timestamp;
use crate::Vector;
use crate::metrics::DirtyFlag;
use prometheus::Histogram;
use std::mem;
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::mpsc;

#[derive(Debug)]
pub(crate) struct Retry {
    _permit: OwnedSemaphorePermit,
    tx: mpsc::WeakUnboundedSender<ShippingLabel>,
}

impl Retry {
    pub(crate) fn new(
        _permit: OwnedSemaphorePermit,
        tx: mpsc::WeakUnboundedSender<ShippingLabel>,
    ) -> Self {
        Self { _permit, tx }
    }
}

pub(crate) struct RetrySender(mpsc::WeakUnboundedSender<ShippingLabel>);

impl Retry {
    pub(crate) fn sender(&self) -> RetrySender {
        RetrySender(self.tx.clone())
    }
}

impl RetrySender {
    pub(crate) fn send(self, shipping_label: ShippingLabel) {
        let Some(tx) = self.0.upgrade() else {
            shipping_label.commit();
            return;
        };
        let Err(shipping_label) = tx.send(shipping_label) else {
            return;
        };
        shipping_label.0.commit();
    }
}

#[derive(Debug)]
enum Guard {
    None,
    Fullscan(#[allow(dead_code)] mpsc::Sender<()>),
    Cdc(Timestamp, Histogram),
}

impl Drop for Guard {
    fn drop(&mut self) {
        if let Self::Cdc(timestamp, histogram) = self {
            histogram.observe(timestamp.elapsed().as_secs_f64())
        }
    }
}

#[derive(Debug)]
struct InfoFullscan {
    primary_key: PrimaryKey,
    timestamp: Timestamp,
    retry: Retry,
    guard: Guard,
}

#[derive(Debug)]
struct InfoCdc {
    primary_key: PrimaryKey,
    retry: Retry,
    guard: Guard,
}

#[derive(Debug)]
struct InfoAddVector {
    partition_id: PartitionId,
    primary_id: PrimaryId,
    vector: Arc<Vector>,
    retry: Retry,
    _guard: Guard,
}

#[derive(Debug)]
struct InfoAddDocument {
    partition_id: PartitionId,
    primary_id: PrimaryId,
    document: Arc<String>,
    retry: Retry,
    _guard: Guard,
}

#[derive(Debug)]
struct InfoRemoveValue {
    partition_id: PartitionId,
    primary_id: PrimaryId,
    retry: Retry,
    _guard: Guard,
}

/// What a change in flight holds until the index has applied it, and drops then.
#[derive(Debug)]
enum Info {
    Empty,
    Fullscan(InfoFullscan),
    Cdc(InfoCdc),
    AddVector(InfoAddVector),
    AddDocument(InfoAddDocument),
    RemoveValue(InfoRemoveValue),
}

impl Info {
    fn extract_guard(&mut self) -> Guard {
        match mem::replace(self, Info::Empty) {
            Info::Fullscan(info) => info.guard,
            Info::Cdc(info) => info.guard,
            _ => Guard::None,
        }
    }
}

/// Tells the monitor of an index, when dropped, that the index has applied the add of a row,
/// so that a remove of the row may follow.
#[derive(Debug)]
pub(crate) struct Applied {
    partition_id: PartitionId,
    primary_id: PrimaryId,
    tx: mpsc::UnboundedSender<(PartitionId, PrimaryId)>,
}

impl Applied {
    pub(crate) fn new(
        partition_id: PartitionId,
        primary_id: PrimaryId,
        tx: mpsc::UnboundedSender<(PartitionId, PrimaryId)>,
    ) -> Self {
        Self {
            partition_id,
            primary_id,
            tx,
        }
    }
}

impl Drop for Applied {
    fn drop(&mut self) {
        _ = self.tx.send((self.partition_id, self.primary_id));
    }
}

#[derive(Debug)]
pub(crate) struct State {
    // Dropped first: the index is marked dirty before a full scan sees the change applied.
    dirty: Option<DirtyFlag>,
    info: Info,
    applied: Option<Applied>,
    #[cfg(any(test, feature = "test-utils"))]
    in_progress_guard: Option<mpsc::Sender<()>>,
}

/// The guard of a change sent to an index, which the index drops once it has applied the change.
#[derive(Debug)]
pub(crate) struct ShippingLabel(Box<State>);

impl Drop for ShippingLabel {
    fn drop(&mut self) {
        let sender = match &self.0.info {
            Info::Empty => return,
            Info::Fullscan(info) => info.retry.sender(),
            Info::Cdc(info) => info.retry.sender(),
            Info::AddVector(info) => info.retry.sender(),
            Info::AddDocument(info) => info.retry.sender(),
            Info::RemoveValue(info) => info.retry.sender(),
        };
        let shipping_label = mem::replace(self, Self::empty());
        sender.send(shipping_label);
    }
}

impl ShippingLabel {
    pub(crate) fn empty() -> Self {
        Self(Box::new(State {
            dirty: None,
            info: Info::Empty,
            applied: None,
            #[cfg(any(test, feature = "test-utils"))]
            in_progress_guard: None,
        }))
    }

    pub(crate) fn fullscan(
        primary_key: PrimaryKey,
        timestamp: Timestamp,
        retry: Retry,
        guard: mpsc::Sender<()>,
    ) -> Self {
        Self(Box::new(State {
            dirty: None,
            info: Info::Fullscan(InfoFullscan {
                primary_key,
                timestamp,
                retry,
                guard: Guard::Fullscan(guard),
            }),
            applied: None,
            #[cfg(any(test, feature = "test-utils"))]
            in_progress_guard: None,
        }))
    }

    pub(crate) fn cdc(
        primary_key: PrimaryKey,
        retry: Retry,
        histogram: Histogram,
        timestamp: Timestamp,
    ) -> Self {
        Self(Box::new(State {
            dirty: None,
            info: Info::Cdc(InfoCdc {
                primary_key,
                retry,
                guard: Guard::Cdc(timestamp, histogram),
            }),
            applied: None,
            #[cfg(any(test, feature = "test-utils"))]
            in_progress_guard: None,
        }))
    }

    pub(crate) async fn add_vector(
        mut self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        vector: Arc<Vector>,
        retry: Retry,
    ) -> Option<Self> {
        let _metrics = self.0.info.extract_guard();
        self.0.info = Info::AddVector(InfoAddVector {
            partition_id,
            primary_id,
            vector,
            retry,
            _guard: _metrics,
        });
        Some(self)
    }

    pub(crate) async fn add_document(
        mut self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        document: Arc<String>,
        retry: Retry,
    ) -> Option<Self> {
        let _metrics = self.0.info.extract_guard();
        self.0.info = Info::AddDocument(InfoAddDocument {
            partition_id,
            primary_id,
            document,
            retry,
            _guard: _metrics,
        });
        Some(self)
    }

    pub(crate) async fn remove_value(
        mut self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        retry: Retry,
    ) -> Option<Self> {
        let _metrics = self.0.info.extract_guard();
        self.0.info = Info::RemoveValue(InfoRemoveValue {
            partition_id,
            primary_id,
            retry,
            _guard: _metrics,
        });
        Some(self)
    }

    pub(crate) fn commit(mut self) {
        // Dropped first: the index is marked dirty before a full scan sees the change applied.
        self.0.dirty = None;

        self.0.info = Info::Empty;
    }

    /// This guard, which also marks its index `dirty` for /metrics when the index drops it, that
    /// is once the index has applied the change (a tantivy index once a reload has made it
    /// searchable).
    pub(crate) fn marking(mut self, dirty: DirtyFlag) -> Self {
        self.0.dirty = Some(dirty);
        self
    }

    /// A guard for another change of the same row, which marks the index dirty when dropped as
    /// this one does, and holds nothing else.
    pub(crate) fn marker(&self) -> Self {
        Self(Box::new(State {
            dirty: self.0.dirty.clone(),
            info: Info::Empty,
            applied: None,
            #[cfg(any(test, feature = "test-utils"))]
            in_progress_guard: self.0.in_progress_guard.clone(),
        }))
    }

    /// Attaches `applied`, which tells the monitor the change is applied when the index calls
    /// `applied` or drops this guard, whichever comes first.
    pub(crate) fn applying(mut self, applied: Applied) -> Self {
        self.0.applied = Some(applied);
        self
    }

    /// Called by an index that holds the guard after applying the change.
    pub(crate) fn applied(&mut self) {
        self.0.applied = None;
    }

    /// Takes this guard, leaving one that only marks the index (`marker`), so that the later
    /// changes of a row, which get the guard left behind, mark the index too.
    pub(crate) fn take(&mut self) -> Self {
        let marker = self.marker();
        std::mem::replace(self, marker)
    }

    pub(crate) fn as_add_vector(&self) -> Option<(PartitionId, PrimaryId, Arc<Vector>)> {
        if let Info::AddVector(info) = &self.0.info {
            Some((info.partition_id, info.primary_id, Arc::clone(&info.vector)))
        } else {
            None
        }
    }

    pub(crate) fn as_add_document(&self) -> Option<(PartitionId, PrimaryId, Arc<String>)> {
        if let Info::AddDocument(info) = &self.0.info {
            Some((
                info.partition_id,
                info.primary_id,
                Arc::clone(&info.document),
            ))
        } else {
            None
        }
    }

    pub(crate) fn as_remove_value(&self) -> Option<(PartitionId, PrimaryId)> {
        if let Info::RemoveValue(info) = &self.0.info {
            Some((info.partition_id, info.primary_id))
        } else {
            None
        }
    }

    pub(crate) fn primary_key(&self) -> Option<PrimaryKey> {
        match &self.0.info {
            Info::Fullscan(info) => Some(info.primary_key.clone()),
            Info::Cdc(info) => Some(info.primary_key.clone()),
            _ => None,
        }
    }

    pub(crate) fn timestamp(&self) -> Option<Timestamp> {
        match &self.0.info {
            Info::Fullscan(info) => Some(info.timestamp),
            Info::Cdc(info) => match info.guard {
                Guard::Cdc(timestamp, _) => Some(timestamp),
                _ => None,
            },
            _ => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self.0.info, Info::Empty)
    }

    #[cfg(test)]
    pub(crate) fn is_fullscan(&self) -> bool {
        matches!(self.0.info, Info::Fullscan(_))
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn with_in_progress_guard(mut self, benches_guard: mpsc::Sender<()>) -> Self {
        self.0.in_progress_guard = Some(benches_guard);
        self
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::sync::Semaphore;

    pub(crate) async fn mock_retry() -> Retry {
        let (tx, _) = mpsc::unbounded_channel();
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore).acquire_owned().await.unwrap();
        Retry::new(permit, tx.downgrade())
    }
}
