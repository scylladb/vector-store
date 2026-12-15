/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::ColumnName;
use crate::DbDriver;
use crate::DbIndexedOperation;
use crate::DbIndexedRow;
use crate::IndexKind;
use crate::IndexMetadata;
use crate::ShippingLabel;
use crate::db_index;
use crate::db_index::DbIndexSession;
use crate::memory::Allocate;
use crate::memory::Memory;
use crate::memory::MemoryExt;
use crate::perf;
use crate::shipping_label;
use anyhow::anyhow;
use scylla::cluster::metadata::ColumnType;
use scylla::cluster::metadata::NativeType;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::time;
use tracing::Instrument;
use tracing::debug;
use tracing::error;
use tracing::error_span;

pub(crate) enum DbFetch {
    ReserveRetry {
        tx: oneshot::Sender<shipping_label::Retry>,
    },
}

pub(crate) trait DbFetchExt {
    async fn reserve_retry(&self) -> Option<shipping_label::Retry>;
}

impl DbFetchExt for mpsc::Sender<DbFetch> {
    async fn reserve_retry(&self) -> Option<shipping_label::Retry> {
        let (tx, rx) = oneshot::channel();
        self.send(DbFetch::ReserveRetry { tx }).await.ok()?;
        rx.await.ok()
    }
}

pub(crate) async fn new<T: DbDriver>(
    db_driver: T,
    db_session: DbIndexSession<T>,
    metadata: &IndexMetadata,
    tx_indexed_row: mpsc::Sender<(DbIndexedRow, ShippingLabel)>,
    memory: mpsc::Sender<Memory>,
) -> anyhow::Result<mpsc::Sender<DbFetch>> {
    let key = metadata.key();

    let (tx_retry, mut rx_retry) = mpsc::unbounded_channel();
    let retry = Arc::new(
        Retry::new(
            db_driver,
            db_session,
            metadata,
            tx_indexed_row.clone(),
            tx_retry.downgrade(),
        )
        .await?,
    );
    tokio::spawn({
        let tx_retry = tx_retry.downgrade();
        async move {
            debug!("starting");
            let rx_allocate = memory.subscribe_allocate().await;
            let mut allocate_prev = Allocate::Can;
            while let Some(shipping_label) = rx_retry.recv().await {
                if retry.tx_indexed_row.is_closed() {
                    shipping_label.commit();
                    break;
                }
                if cannot_allocate_memory(&rx_allocate, &mut allocate_prev) {
                    const SLEEP_DURATION: Duration = Duration::from_millis(100);
                    time::sleep(SLEEP_DURATION).await;
                    let Some(tx_retry) = tx_retry.upgrade() else {
                        shipping_label.commit();
                        break;
                    };
                    let Err(shipping_label) = tx_retry.send(shipping_label) else {
                        continue;
                    };
                    shipping_label.0.commit();
                    break;
                }
                let retry = Arc::clone(&retry);
                tokio::spawn(async move { retry.process(shipping_label).await });
            }
            debug!("finished");
        }
        .instrument(error_span!("db_fetch_row", "{}", key))
    });

    let (tx_fetch, mut rx_fetch) = mpsc::channel(perf::channel_size().get());
    tokio::spawn(
        async move {
            debug!("starting");
            let semaphore = Arc::new(Semaphore::new(perf::rows_in_flow().get()));
            while let Some(msg) = rx_fetch.recv().await {
                if tx_indexed_row.is_closed() {
                    break;
                }
                match msg {
                    DbFetch::ReserveRetry { tx } => {
                        let permit = Arc::clone(&semaphore)
                            .acquire_owned()
                            .await
                            .expect("semaphore should not be closed");
                        let retry = shipping_label::Retry::new(permit, tx_retry.downgrade());
                        _ = tx.send(retry);
                    }
                }
            }
            debug!("finished");
        }
        .instrument(error_span!("db_fetch", "{}", key)),
    );

    Ok(tx_fetch)
}

fn cannot_allocate_memory(
    rx_allocate: &watch::Receiver<Allocate>,
    allocate_prev: &mut Allocate,
) -> bool {
    let allocate = *rx_allocate.borrow();
    if allocate == Allocate::Cannot {
        if *allocate_prev == Allocate::Can {
            error!("Unable to process retry loop: not enough memory to reserve more space");
        }
        *allocate_prev = allocate;
        return true;
    }
    *allocate_prev = allocate;
    false
}

struct Retry<T: DbDriver> {
    db_driver: T,
    db_session: DbIndexSession<T>,
    st_fetch_row: Arc<T::Statement>,
    tx_indexed_row: mpsc::Sender<(DbIndexedRow, ShippingLabel)>,
    tx_retry: mpsc::WeakUnboundedSender<ShippingLabel>,
    target_columns_len: NonZeroUsize,
    columns_len_expected: usize,
    kind: IndexKind,
    alternator_decode_types: Box<[Option<NativeType>]>,
}

impl<T: DbDriver> Retry<T> {
    async fn new(
        db_driver: T,
        db_session: DbIndexSession<T>,
        metadata: &IndexMetadata,
        tx_indexed_row: mpsc::Sender<(DbIndexedRow, ShippingLabel)>,
        tx_retry: mpsc::WeakUnboundedSender<ShippingLabel>,
    ) -> anyhow::Result<Self> {
        let session = db_session.wait_for_session().await?;

        let st_fetch_row = Arc::new(db_driver.prepare_fetch_row(&session, metadata).await?);

        let cluster = db_driver.cluster(&session);
        let table = db_driver
            .table(&cluster, &metadata.keyspace_name, &metadata.table_name)
            .ok_or_else(|| {
                anyhow!(
                    "table {}.{} does not exist",
                    metadata.keyspace_name,
                    metadata.table_name
                )
            })?;

        let nonpk_partition_key_columns: Box<[_]> = metadata
            .nonpk_partition_key_columns()
            .into_iter()
            .flatten()
            .cloned()
            .collect();

        let filtering_columns: Arc<[_]> = metadata.nonpk_filtering_columns().cloned().collect();

        let real_columns: HashMap<ColumnName, NativeType> = db_driver
            .columns(table)
            .filter_map(|(name, coltype)| {
                if let ColumnType::Native(typ) = &coltype.typ {
                    Some((name, typ.clone()))
                } else {
                    None
                }
            })
            .collect();

        let alternator_decode_types = db_index::alternator_decode_types(
            nonpk_partition_key_columns
                .iter()
                .chain(filtering_columns.iter()),
            metadata,
            &real_columns,
        );

        let target_columns_len = metadata.target_columns.len();
        let columns_len_expected = (target_columns_len.get()
            + nonpk_partition_key_columns.len()
            + filtering_columns.len())
            * 2;

        Ok(Self {
            db_driver,
            db_session,
            st_fetch_row,
            tx_indexed_row,
            tx_retry,
            target_columns_len,
            columns_len_expected,
            kind: metadata.kind.clone(),
            alternator_decode_types,
        })
    }

    async fn process(&self, shipping_label: ShippingLabel) {
        if self.tx_indexed_row.is_closed() {
            shipping_label.commit();
            return;
        }
        let Some(primary_key) = shipping_label.primary_key() else {
            debug!("skipping retry for shipping label without primary key: {shipping_label:?}");
            shipping_label.commit();
            return;
        };
        let Some(timestamp) = shipping_label.timestamp() else {
            debug!("skipping retry for shipping label without timestamp: {shipping_label:?}");
            shipping_label.commit();
            return;
        };
        let Ok(session) = self.db_session.wait_for_session().await else {
            // index not available anymore
            shipping_label.commit();
            return;
        };
        let rows_result = match self
            .db_driver
            .execute_fetch_row(&session, &self.st_fetch_row, &primary_key)
            .await
        {
            Ok(rows_result) => rows_result,
            Err(err) => {
                debug!("unable to execute_fetch_row: {err:#}");
                if let Some(tx_retry) = self.tx_retry.upgrade() {
                    if let Err(shipping_label) = tx_retry.send(shipping_label) {
                        shipping_label.0.commit();
                    }
                } else {
                    shipping_label.commit();
                }
                return;
            }
        };

        let Some(row) = rows_result else {
            // If no row is found for the primary key, it is deleted
            if let Err(indexed_row) = self
                .tx_indexed_row
                .send((
                    DbIndexedRow {
                        primary_key,
                        operation: DbIndexedOperation::Delete(timestamp),
                    },
                    shipping_label,
                ))
                .await
            {
                indexed_row.0.1.commit();
            }
            return;
        };

        if row.columns.len() != self.columns_len_expected {
            error!(
                "unexpected number of columns in row: \
                expected {columns_len_expected}, got {received_len}",
                columns_len_expected = self.columns_len_expected,
                received_len = row.columns.len()
            );
            shipping_label.commit();
            return;
        }

        let values = match db_index::parse_values(
            row.columns,
            Some(timestamp),
            self.target_columns_len,
            &self.kind,
            &self.alternator_decode_types,
        ) {
            Ok(values) => values,
            Err(err) => {
                error!("error during parsing row values: {err:#}");
                shipping_label.commit();
                return;
            }
        };
        if let Err(indexed_row) = self
            .tx_indexed_row
            .send((
                DbIndexedRow {
                    primary_key,
                    operation: DbIndexedOperation::Upsert(values),
                },
                shipping_label,
            ))
            .await
        {
            indexed_row.0.1.commit();
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn mock_db_fetch(
        limit: usize,
    ) -> (
        mpsc::Sender<DbFetch>,
        mpsc::UnboundedReceiver<ShippingLabel>,
    ) {
        let (tx_fetch, mut rx_fetch) = mpsc::channel(1);
        let (tx_retry, rx_retry) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let semaphore = Arc::new(Semaphore::new(limit));

            while let Some(msg) = rx_fetch.recv().await {
                match msg {
                    DbFetch::ReserveRetry { tx } => {
                        let permit = Arc::clone(&semaphore)
                            .acquire_owned()
                            .await
                            .expect("semaphore should not be closed");
                        let retry = shipping_label::Retry::new(permit, tx_retry.downgrade());
                        _ = tx.send(retry);
                    }
                }
            }
        });
        (tx_fetch, rx_retry)
    }
}
