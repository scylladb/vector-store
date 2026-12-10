/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::PrimaryId;
use crate::Timestamp;
use crate::metrics::DirtyFlag;
use prometheus::Histogram;
use tokio::sync::mpsc;

#[derive(Debug)]
struct InfoFullscan {
    _guard: mpsc::Sender<()>,
}

#[derive(Debug)]
struct InfoCdc {
    histogram: Histogram,
    timestamp: Timestamp,
}

impl Drop for InfoCdc {
    fn drop(&mut self) {
        self.histogram
            .observe(self.timestamp.elapsed().as_secs_f64());
    }
}

/// What a change in flight holds until the index has applied it, and drops then.
#[derive(Debug)]
enum Info {
    Empty,
    Fullscan(#[allow(dead_code)] InfoFullscan),
    Cdc(#[allow(dead_code)] InfoCdc),
}

/// Tells the monitor of an index, when dropped, that the index has applied the add of a row,
/// so that a remove of the row may follow.
#[derive(Debug)]
pub(crate) struct Applied {
    primary_id: PrimaryId,
    tx: mpsc::UnboundedSender<PrimaryId>,
}

impl Applied {
    pub(crate) fn new(primary_id: PrimaryId, tx: mpsc::UnboundedSender<PrimaryId>) -> Self {
        Self { primary_id, tx }
    }
}

impl Drop for Applied {
    fn drop(&mut self) {
        _ = self.tx.send(self.primary_id);
    }
}

#[derive(Debug)]
pub(crate) struct State {
    // Dropped first: the index is marked dirty before a full scan sees the change applied.
    dirty: Option<DirtyFlag>,
    _info: Info,
    applied: Option<Applied>,
    #[cfg(feature = "in-progress")]
    in_progress_guard: Option<mpsc::Sender<()>>,
}

/// The guard of a change sent to an index, which the index drops once it has applied the change.
#[derive(Debug)]
pub(crate) struct ShippingLabel(Box<State>);

impl ShippingLabel {
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self(Box::new(State {
            dirty: None,
            _info: Info::Empty,
            applied: None,
            #[cfg(feature = "in-progress")]
            in_progress_guard: None,
        }))
    }

    pub(crate) fn fullscan(_guard: mpsc::Sender<()>) -> Self {
        Self(Box::new(State {
            dirty: None,
            _info: Info::Fullscan(InfoFullscan { _guard }),
            applied: None,
            #[cfg(feature = "in-progress")]
            in_progress_guard: None,
        }))
    }

    pub(crate) fn cdc(histogram: Histogram, timestamp: Timestamp) -> Self {
        Self(Box::new(State {
            dirty: None,
            _info: Info::Cdc(InfoCdc {
                histogram,
                timestamp,
            }),
            applied: None,
            #[cfg(feature = "in-progress")]
            in_progress_guard: None,
        }))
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
            _info: Info::Empty,
            applied: None,
            #[cfg(feature = "in-progress")]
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

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self.0._info, Info::Empty)
    }

    #[cfg(test)]
    pub(crate) fn is_fullscan(&self) -> bool {
        matches!(self.0._info, Info::Fullscan(_))
    }

    #[cfg(feature = "in-progress")]
    pub(crate) fn with_in_progress_guard(
        mut self,
        benches_guard: Option<mpsc::Sender<()>>,
    ) -> Self {
        self.0.in_progress_guard = benches_guard;
        self
    }
}
