/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::IndexKey;
use crate::Limit;
use crate::PrimaryKey;
use crate::ShippingLabel;
use crate::table::PrimaryId;
use crate::vs_index::CountR;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

pub(crate) type FtsSearchR = anyhow::Result<(Vec<PrimaryKey>, Vec<f32>)>;
/// One excerpt per document, in order; the channel closes early if highlighting fails.
pub(crate) type FtsHighlightR = anyhow::Result<mpsc::Receiver<Option<String>>>;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FtsStats {
    pub(crate) num_docs: u64,
    pub(crate) size_bytes: u64,
    pub(crate) segment_count: usize,
}

pub(crate) type FtsStatsR = anyhow::Result<FtsStats>;

pub(crate) enum FtsIndex {
    MutationsInFlow {
        tx: oneshot::Sender<anyhow::Result<NonZeroUsize>>,
    },
    AddDocument {
        primary_id: PrimaryId,
        document: Arc<String>,
        shipping_label: ShippingLabel,
    },
    RemoveDocument {
        primary_id: PrimaryId,
        shipping_label: ShippingLabel,
    },
    Count {
        index_key: IndexKey,
        tx: oneshot::Sender<CountR>,
    },
    Search {
        index_key: IndexKey,
        query: String,
        limit: Limit,
        tx: oneshot::Sender<FtsSearchR>,
    },
    Highlight {
        index_key: IndexKey,
        query: String,
        documents: mpsc::Receiver<String>,
        tx: oneshot::Sender<FtsHighlightR>,
    },
    Stats {
        index_key: IndexKey,
        tx: oneshot::Sender<FtsStatsR>,
    },
    Commit,
}

pub(crate) trait FtsIndexExt {
    async fn mutations_in_flow(&self) -> anyhow::Result<NonZeroUsize>;
    async fn add_document(
        &self,
        primary_id: PrimaryId,
        document: Arc<String>,
        shipping_label: ShippingLabel,
    ) -> anyhow::Result<()>;
    async fn remove_document(
        &self,
        primary_id: PrimaryId,
        shipping_label: ShippingLabel,
    ) -> anyhow::Result<()>;
    async fn count(&self, index_key: IndexKey) -> CountR;
    async fn search(&self, index_key: IndexKey, query: String, limit: Limit) -> FtsSearchR;
    async fn highlight(
        &self,
        index_key: IndexKey,
        query: String,
        documents: mpsc::Receiver<String>,
    ) -> FtsHighlightR;
    async fn stats(&self, index_key: IndexKey) -> FtsStatsR;
    async fn commit(&self);
}

impl FtsIndexExt for mpsc::Sender<FtsIndex> {
    async fn mutations_in_flow(&self) -> anyhow::Result<NonZeroUsize> {
        let (tx, rx) = oneshot::channel();
        self.send(FtsIndex::MutationsInFlow { tx }).await?;
        rx.await?
    }

    async fn add_document(
        &self,
        primary_id: PrimaryId,
        document: Arc<String>,
        shipping_label: ShippingLabel,
    ) -> anyhow::Result<()> {
        Ok(self
            .send(FtsIndex::AddDocument {
                primary_id,
                document,
                shipping_label,
            })
            .await?)
    }

    async fn remove_document(
        &self,
        primary_id: PrimaryId,
        shipping_label: ShippingLabel,
    ) -> anyhow::Result<()> {
        Ok(self
            .send(FtsIndex::RemoveDocument {
                primary_id,
                shipping_label,
            })
            .await?)
    }

    async fn count(&self, index_key: IndexKey) -> CountR {
        let (tx, rx) = oneshot::channel();
        self.send(FtsIndex::Count { index_key, tx }).await?;
        rx.await?
    }

    async fn search(&self, index_key: IndexKey, query: String, limit: Limit) -> FtsSearchR {
        let (tx, rx) = oneshot::channel();
        self.send(FtsIndex::Search {
            index_key,
            query,
            limit,
            tx,
        })
        .await?;
        rx.await?
    }

    async fn highlight(
        &self,
        index_key: IndexKey,
        query: String,
        documents: mpsc::Receiver<String>,
    ) -> FtsHighlightR {
        let (tx, rx) = oneshot::channel();
        self.send(FtsIndex::Highlight {
            index_key,
            query,
            documents,
            tx,
        })
        .await?;
        rx.await?
    }

    async fn stats(&self, index_key: IndexKey) -> FtsStatsR {
        let (tx, rx) = oneshot::channel();
        self.send(FtsIndex::Stats { index_key, tx }).await?;
        rx.await?
    }

    async fn commit(&self) {
        _ = self.send(FtsIndex::Commit).await;
    }
}
