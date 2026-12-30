/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::ColumnName;
use crate::DbDriver;
use crate::DbIndexedOperation;
use crate::DbIndexedRow;
use crate::IndexKey;
use crate::IndexMetadata;
use crate::Metrics;
use crate::NonemptyArc;
use crate::PrimaryKey;
use crate::ShippingLabel;
use crate::Timestamp;
use crate::db_fetch::DbFetch;
use crate::db_fetch::DbFetchExt;
use anyhow::anyhow;
use async_trait::async_trait;
use scylla::value::CqlValue;
use scylla_cdc::consumer::CDCRow;
use scylla_cdc::consumer::Consumer;
use scylla_cdc::consumer::ConsumerFactory;
use scylla_cdc::consumer::OperationType;
use std::sync::Arc;
#[cfg(any(test, feature = "test-utils"))]
use tap::Pipe;
use tokio::sync::mpsc;
use tracing::debug;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    Upsert,
    Delete,
}

struct CdcConsumerData<T: DbDriver> {
    #[cfg_attr(not(any(test, feature = "test-utils")), expect(dead_code))]
    db_driver: T,
    index_key: IndexKey,
    primary_key_columns: NonemptyArc<ColumnName>,
    tx_indexed_row: mpsc::Sender<(DbIndexedRow, ShippingLabel)>,
    db_fetch: mpsc::Sender<DbFetch>,
    metrics: Arc<Metrics>,
}

struct CdcConsumer<T: DbDriver> {
    consumer_data: Arc<CdcConsumerData<T>>,
    primary_key: Arc<Vec<CqlValue>>,
    timestamp: Timestamp,
    operation: Operation,
}

impl<T: DbDriver> CdcConsumer<T> {
    async fn process_row(&self) {
        if matches!(self.operation, Operation::Upsert) {
            self.process_upsert().await;
        } else {
            self.process_delete().await;
        }
    }

    async fn process_upsert(&self) {
        let Some(fetch_retry) = self.consumer_data.db_fetch.reserve_retry().await else {
            debug!(
                "Missing FetchRetry for index {key}",
                key = self.consumer_data.index_key
            );
            return;
        };
        let primary_key: PrimaryKey = self.primary_key.iter().cloned().collect();
        let timestamp = self.timestamp;

        let sender = fetch_retry.sender();
        let shipping_label = ShippingLabel::cdc(
            primary_key.clone(),
            fetch_retry,
            self.consumer_data.metrics.indexing_lag.with_label_values(&[
                self.consumer_data.index_key.keyspace().as_ref(),
                self.consumer_data.index_key.index().as_ref(),
            ]),
            timestamp,
        );

        #[cfg(any(test, feature = "test-utils"))]
        let shipping_label = shipping_label.pipe(|shipping_label| {
            if let Some(in_progress_guard) = self
                .consumer_data
                .db_driver
                .make_in_progress_guard(&primary_key)
            {
                shipping_label.with_in_progress_guard(in_progress_guard)
            } else {
                shipping_label
            }
        });

        sender.send(shipping_label);
    }

    async fn process_delete(&self) {
        let Some(fetch_retry) = self.consumer_data.db_fetch.reserve_retry().await else {
            debug!(
                "Missing FetchRetry for index {key}",
                key = self.consumer_data.index_key
            );
            return;
        };
        let primary_key = self.primary_key.iter().cloned().collect();
        let row = DbIndexedRow {
            primary_key,
            operation: DbIndexedOperation::Delete(self.timestamp),
        };
        let shipping_label = ShippingLabel::cdc(
            row.primary_key.clone(),
            fetch_retry,
            self.consumer_data.metrics.indexing_lag.with_label_values(&[
                self.consumer_data.index_key.keyspace().as_ref(),
                self.consumer_data.index_key.index().as_ref(),
            ]),
            self.timestamp,
        );

        #[cfg(any(test, feature = "test-utils"))]
        let shipping_label = shipping_label.pipe(|shipping_label| {
            if let Some(in_progress_guard) = self
                .consumer_data
                .db_driver
                .make_in_progress_guard(&row.primary_key)
            {
                shipping_label.with_in_progress_guard(in_progress_guard)
            } else {
                shipping_label
            }
        });

        let _ = self
            .consumer_data
            .tx_indexed_row
            .send((row, shipping_label))
            .await;
    }
}

#[async_trait]
impl<T: DbDriver> Consumer for CdcConsumer<T> {
    async fn consume_cdc(&mut self, mut row: CDCRow<'_>) -> anyhow::Result<()> {
        if self.consumer_data.tx_indexed_row.is_closed() {
            // a consumer should be closed now, some concurrent tasks could stay in a pipeline
            return Ok(());
        }

        let operation = match row.operation {
            OperationType::PartitionDelete | OperationType::RowDelete => Operation::Delete,

            OperationType::RowUpdate | OperationType::RowInsert | OperationType::PostImage => {
                Operation::Upsert
            }

            OperationType::PreImage
            | OperationType::RowRangeDelInclLeft
            | OperationType::RowRangeDelExclLeft
            | OperationType::RowRangeDelInclRight
            | OperationType::RowRangeDelExclRight => {
                // These operations are unsupported by our CDC reader, skip them.
                return Ok(());
            }
        };

        let Some(primary_key) = self
            .consumer_data
            .primary_key_columns
            .iter()
            .map(|column| row.take_value(column.as_ref()))
            .collect::<Option<Vec<_>>>()
        else {
            // If any primary key column is missing skip this row.
            return Ok(());
        };

        let timestamp = row
            .time
            .try_into()
            .map_err(|err| anyhow!("CDC error: converting row.time: {err}"))?;

        if timestamp == self.timestamp
            && &primary_key == self.primary_key.as_ref()
            && operation == self.operation
        {
            // Skip duplicate rows with the same primary key and timestamp.
            return Ok(());
        }
        self.primary_key = Arc::new(primary_key);
        self.timestamp = timestamp;
        self.operation = operation;

        self.process_row().await;

        Ok(())
    }
}

pub(super) struct CdcConsumerFactory<T: DbDriver>(Arc<CdcConsumerData<T>>);

#[async_trait]
impl<T: DbDriver> ConsumerFactory for CdcConsumerFactory<T> {
    async fn new_consumer(&self) -> Box<dyn Consumer> {
        Box::new(CdcConsumer {
            consumer_data: Arc::clone(&self.0),
            primary_key: Arc::new(vec![]),
            timestamp: Timestamp::MIN,
            operation: Operation::Upsert,
        })
    }
}

impl<T: DbDriver> CdcConsumerFactory<T> {
    pub(super) async fn new(
        db_driver: T,
        metadata: &IndexMetadata,
        metrics: Arc<Metrics>,
        tx_indexed_row: mpsc::Sender<(DbIndexedRow, ShippingLabel)>,
        db_fetch: mpsc::Sender<DbFetch>,
    ) -> anyhow::Result<Self> {
        let primary_key_columns = metadata.primary_key_columns.clone();

        Ok(Self(Arc::new(CdcConsumerData {
            db_driver,
            index_key: metadata.key(),
            primary_key_columns,
            tx_indexed_row,
            db_fetch,
            metrics,
        })))
    }
}
