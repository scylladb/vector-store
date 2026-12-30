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

pub(crate) type PatternLikeR = anyhow::Result<Vec<PrimaryKey>>;

pub(crate) enum PatternIndex {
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
    Like {
        index_key: IndexKey,
        pattern: String,
        limit: Limit,
        tx: oneshot::Sender<PatternLikeR>,
    },
    Commit,
}

pub(crate) trait PatternIndexExt {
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
    async fn like(&self, index_key: IndexKey, pattern: String, limit: Limit) -> PatternLikeR;
    async fn commit(&self);
}

impl PatternIndexExt for mpsc::Sender<PatternIndex> {
    async fn mutations_in_flow(&self) -> anyhow::Result<NonZeroUsize> {
        let (tx, rx) = oneshot::channel();
        self.send(PatternIndex::MutationsInFlow { tx }).await?;
        rx.await?
    }

    async fn add_document(
        &self,
        primary_id: PrimaryId,
        document: Arc<String>,
        shipping_label: ShippingLabel,
    ) -> anyhow::Result<()> {
        Ok(self
            .send(PatternIndex::AddDocument {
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
            .send(PatternIndex::RemoveDocument {
                primary_id,
                shipping_label,
            })
            .await?)
    }

    async fn count(&self, index_key: IndexKey) -> CountR {
        let (tx, rx) = oneshot::channel();
        self.send(PatternIndex::Count { index_key, tx }).await?;
        rx.await?
    }

    async fn like(&self, index_key: IndexKey, pattern: String, limit: Limit) -> PatternLikeR {
        let (tx, rx) = oneshot::channel();
        self.send(PatternIndex::Like {
            index_key,
            pattern,
            limit,
            tx,
        })
        .await?;
        rx.await?
    }

    async fn commit(&self) {
        _ = self.send(PatternIndex::Commit).await;
    }
}
