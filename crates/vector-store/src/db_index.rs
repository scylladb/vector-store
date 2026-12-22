/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::ColumnName;
use crate::Config;
use crate::DbDriver;
use crate::DbIndexedOperation;
use crate::DbIndexedRow;
use crate::DbIndexedValue;
use crate::IndexKind;
use crate::IndexMetadata;
use crate::KeyspaceIdentifier;
use crate::Metrics;
use crate::NonRetryable;
use crate::NonemptyArc;
use crate::NonemptyBox;
use crate::Percentage;
use crate::PrimaryKey;
use crate::Progress;
use crate::ShippingLabel;
use crate::Timestamp;
use crate::Vector;
use crate::db_cdc;
use crate::db_cdc::CdcReaderConfig;
use crate::db_fetch;
use crate::db_fetch::DbFetch;
use crate::db_fetch::DbFetchExt;
use crate::db_value::DbValue;
use crate::internals::Internals;
use crate::invariant_key::InvariantKey;
use crate::memory::Memory;
use crate::node_state::Event;
use crate::node_state::NodeState;
use crate::node_state::NodeStateExt;
use crate::perf;
use crate::timestamp::Timestamped;
use anyhow::Context;
use anyhow::anyhow;
use anyhow::bail;
use futures::Stream;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use itertools::Itertools;
use scylla::cluster::metadata::ColumnType;
use scylla::cluster::metadata::NativeType;
use scylla::routing::Token;
use scylla::value::CqlValue;
use std::collections::HashMap;
use std::iter;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tap::Pipe;
use tokio::sync::Notify;
use tokio::sync::Semaphore;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::Instrument;
use tracing::debug;
use tracing::error;
use tracing::error_span;
use tracing::info;
use tracing::trace;
use tracing::warn;

type GetTableColumnsR = Arc<HashMap<ColumnName, NativeType>>;
type RangeScanResult = anyhow::Result<
    Pin<Box<dyn Stream<Item = anyhow::Result<DbIndexedRow>> + std::marker::Send>>,
    anyhow::Error,
>;

const START_RETRY_TIMEOUT: Duration = Duration::from_millis(100);
const RETRY_TIMEOUT_LIMIT: Duration = Duration::from_secs(16);
const INCREASE_RATE: u32 = 2;

impl From<u64> for Percentage {
    fn from(value: u64) -> Self {
        Percentage::try_from((value as f64 / u64::MAX as f64) * 100.0).unwrap()
    }
}

impl From<u64> for Progress {
    fn from(value: u64) -> Self {
        if value == u64::MAX {
            Progress::Done
        } else {
            Progress::InProgress(Percentage::from(value))
        }
    }
}

pub(crate) enum DbIndex {
    GetTableColumns {
        tx: oneshot::Sender<GetTableColumnsR>,
    },
    FullScanProgress {
        tx: oneshot::Sender<Progress>,
    },
    GetVectors {
        keys: Vec<PrimaryKey>,
        tx: oneshot::Sender<anyhow::Result<Vec<Option<Vector>>>>,
    },
}

pub(crate) trait DbIndexExt {
    async fn get_table_columns(&self) -> GetTableColumnsR;
    async fn full_scan_progress(&self) -> Progress;
    async fn get_vectors(&self, keys: Vec<PrimaryKey>) -> anyhow::Result<Vec<Option<Vector>>>;
}

impl DbIndexExt for mpsc::Sender<DbIndex> {
    async fn get_table_columns(&self) -> GetTableColumnsR {
        let (tx, rx) = oneshot::channel();
        self.send(DbIndex::GetTableColumns { tx })
            .await
            .expect("internal actor should receive request");
        rx.await.expect("internal actor should send response")
    }

    async fn full_scan_progress(&self) -> Progress {
        let (tx, rx) = oneshot::channel();
        self.send(DbIndex::FullScanProgress { tx })
            .await
            .expect("internal actor should receive request");
        rx.await.expect("internal actor should send response")
    }

    async fn get_vectors(&self, keys: Vec<PrimaryKey>) -> anyhow::Result<Vec<Option<Vector>>> {
        let (tx, rx) = oneshot::channel();
        self.send(DbIndex::GetVectors { keys, tx })
            .await
            .map_err(|e| anyhow!("get_vectors: db_index actor is not available: {}", e))?;
        rx.await
            .map_err(|e| anyhow!("get_vectors: db_index actor dropped the request: {}", e))?
    }
}

/// A wrapper around a Session watch.
#[derive(Clone)]
pub(crate) struct DbIndexSession<T: DbDriver> {
    session_rx: watch::Receiver<Option<T::Session>>,
    alive_rx: watch::Receiver<bool>,
}

impl<T: DbDriver> DbIndexSession<T> {
    fn new(session_rx: watch::Receiver<Option<T::Session>>) -> (Self, SessionGuard) {
        let (alive_tx, alive_rx) = watch::channel(true);
        (
            Self {
                session_rx,
                alive_rx,
            },
            SessionGuard(alive_tx),
        )
    }

    /// Waits for a session to be available, or returns an error if the index is no longer alive.
    pub(crate) async fn wait_for_session(&self) -> anyhow::Result<T::Session> {
        let mut session_rx = self.session_rx.clone();
        let mut alive_rx = self.alive_rx.clone();
        tokio::select! {
            biased;

            _ = alive_rx.wait_for(|alive| !alive) => {
                bail!("DbIndexSession is no longer alive");
            }

            session = session_rx.wait_for(|session| session.is_some()) => {
                session.map(|session| session.as_ref().unwrap().clone())
                    .map_err(|err| anyhow!("DbIndexSession: session stream is no longer alive: {err}"))
            }
        }
    }

    /// Waits for a session change, or returns None if the index is no longer alive.
    pub(crate) async fn wait_for_changed(&mut self) -> Option<Option<T::Session>> {
        tokio::select! {
            biased;

            _ = self.alive_rx.wait_for(|alive| !alive) => {
                None
            }

            result = self.session_rx.changed() => {
                if result.is_err() {
                    return None;
                }
                Some(self.session_rx.borrow_and_update().clone())
            }
        }
    }

    /// Returns current session or returns None if the index is no longer alive.
    pub(crate) fn current(&self) -> Option<Option<T::Session>> {
        self.alive_rx
            .borrow()
            .then(|| self.session_rx.borrow().clone())
    }

    /// Marks the session as changed, so that wait_for_changed() will return immediately.
    pub(crate) fn mark_changed(&mut self) {
        self.session_rx.mark_changed();
    }

    /// Waits until index is no longer alive.
    pub(crate) async fn wait_for_dead(&mut self) {
        _ = self.alive_rx.wait_for(|alive| !alive).await;
    }
}

struct SessionGuard(watch::Sender<bool>);

impl Drop for SessionGuard {
    fn drop(&mut self) {
        let _ = self.0.send(false);
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn new<T: DbDriver>(
    config_rx: watch::Receiver<Arc<Config>>,
    db_driver: T,
    session_rx: watch::Receiver<Option<T::Session>>,
    metadata: IndexMetadata,
    node_state: mpsc::Sender<NodeState>,
    internals: mpsc::Sender<Internals>,
    memory: mpsc::Sender<Memory>,
    metrics: Arc<Metrics>,
    cdc_error_notify: Arc<Notify>,
) -> anyhow::Result<(
    mpsc::Sender<DbIndex>,
    mpsc::Receiver<(DbIndexedRow, ShippingLabel)>,
)> {
    let key = metadata.key();

    let (tx_index, mut rx_index) = mpsc::channel(perf::channel_size().into());
    let (tx_embeddings, rx_embeddings) = mpsc::channel(perf::channel_size().into());

    let (db_session, session_guard) = DbIndexSession::new(session_rx);

    let statements =
        Arc::new(Statements::new(db_driver.clone(), db_session.clone(), metadata.clone()).await?);

    let fetch_permits = Arc::new(Semaphore::new(concurrency_limit()));

    let db_fetch = db_fetch::new(
        db_driver.clone(),
        db_session.clone(),
        &metadata,
        tx_embeddings.clone(),
        memory,
    )
    .await?;

    // Create wide-framed CDC actor
    let cdc_wide = db_cdc::new(
        config_rx.clone(),
        db_driver.clone(),
        db_session.clone(),
        metadata.clone(),
        internals.clone(),
        metrics.clone(),
        tx_embeddings.clone(),
        db_fetch.clone(),
        CdcReaderConfig::Wide,
    );

    // Create fine-grained CDC actor
    let cdc_fine = db_cdc::new(
        config_rx,
        db_driver,
        db_session.clone(),
        metadata.clone(),
        internals,
        metrics,
        tx_embeddings.clone(),
        db_fetch.clone(),
        CdcReaderConfig::Fine,
    );

    // Monitor CDC actor channels for closure to notify about errors, or
    // exit when the main db_index task signals shutdown.
    tokio::spawn({
        let mut db_session = db_session.clone();
        async move {
            tokio::select! {
                _ = cdc_wide.closed() => cdc_error_notify.notify_one(),
                _ = cdc_fine.closed() => cdc_error_notify.notify_one(),
                _ = db_session.wait_for_dead() => {}
            }
        }
    });

    // Spawn main task for full scan and message processing
    tokio::spawn(
        async move {
            debug!("starting");
            let completed_scan_length = Arc::new(AtomicU64::new(0));
            node_state
                .send_event(Event::FullScanStarted(metadata.clone()))
                .await;

            info!("starting full scan on {}", metadata.key());

            let mut initial_scan = Box::pin(Arc::clone(&statements).initial_scan(
                tx_embeddings.clone(),
                db_fetch,
                completed_scan_length.clone(),
            ));

            // Initial scan and message processing loop
            let cancel = loop {
                tokio::select! {
                    result = &mut initial_scan => {
                        if let Err(err) = result {
                            error!(
                                "error during full scan of index {key}: {err}",
                                key = metadata.key()
                            );
                            break true;
                        }
                        break false;
                    }

                    msg = rx_index.recv() => {
                        match msg {
                            Some(msg) => {
                                tokio::spawn(process(
                                        Arc::clone(&statements),
                                        msg,
                                        completed_scan_length.clone(),
                                        Arc::clone(&fetch_permits)
                                ));
                            }
                            None => {
                                info!(
                                    "shutdown during full scan of index {key}",
                                    key = metadata.key()
                                );
                                break true;
                            }
                        }
                    }
                }
            };

            if cancel {
                info!("cancelling full scan of index {key}", key = metadata.key());
            } else {
                info!("finished full scan on {key}", key = metadata.key());
                node_state
                    .send_event(Event::FullScanFinished(metadata.clone()))
                    .await;
            }

            // Continue processing messages after scan completes
            while let Some(msg) = rx_index.recv().await {
                tokio::spawn(process(
                    Arc::clone(&statements),
                    msg,
                    completed_scan_length.clone(),
                    Arc::clone(&fetch_permits),
                ));
            }

            drop(session_guard);
            debug!("finished");
        }
        .instrument(error_span!("db_index", "{}", key)),
    );

    Ok((tx_index, rx_embeddings))
}

async fn process<T: DbDriver>(
    statements: Arc<Statements<T>>,
    msg: DbIndex,
    completed_scan_length: Arc<AtomicU64>,
    fetch_permits: Arc<Semaphore>,
) {
    match msg {
        DbIndex::GetTableColumns { tx } => tx
            .send(statements.get_table_columns())
            .unwrap_or_else(|_| trace!("process: Db::GetTableColumns: unable to send response")),
        DbIndex::FullScanProgress { tx } => {
            let completed_scan_length =
                completed_scan_length.load(std::sync::atomic::Ordering::Relaxed);

            if tx.send(Progress::from(completed_scan_length)).is_err() {
                trace!("process: Db::FullScanProgress: unable to send response");
            }
        }

        DbIndex::GetVectors { keys, tx } => {
            if tx
                .send(statements.fetch_vectors(keys, fetch_permits).await)
                .is_err()
            {
                trace!("process: DbIndex::GetVectors: unable to send response");
            }
        }
    }
}

struct Statements<T: DbDriver> {
    db_driver: T,
    db_session: DbIndexSession<T>,
    primary_key_columns: NonemptyArc<ColumnName>,
    target_columns: NonemptyArc<ColumnName>,
    nonpk_partition_key_columns: Box<[ColumnName]>,
    filtering_columns: Arc<[ColumnName]>,
    table_columns: GetTableColumnsR,
    /// Aligned with nonpk_partition_key_columns + filtering_columns: the
    /// NativeType to decode each one's raw ":attrs" value as, or None for a
    /// real CQL column. See parse_values().
    alternator_decode_types: Box<[Option<NativeType>]>,
    st_range_scan: T::Statement,
    st_fetch_vector: T::Statement,
    kind: IndexKind,
}

impl<T: DbDriver> Statements<T> {
    async fn new(
        db_driver: T,
        db_session: DbIndexSession<T>,
        metadata: IndexMetadata,
    ) -> anyhow::Result<Self> {
        let session = db_session.wait_for_session().await?;

        db_driver.await_schema_agreement(&session).await?;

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

        let primary_key_columns = metadata.primary_key_columns.clone();
        let nonpk_partition_key_columns: Box<[_]> = metadata
            .nonpk_partition_key_columns()
            .into_iter()
            .flatten()
            .cloned()
            .collect();

        anyhow::ensure!(
            primary_key_columns.len().get() <= InvariantKey::MAX_COLUMNS,
            "table {}.{} has {} primary key columns, but at most {} are supported",
            metadata.keyspace_name,
            metadata.table_name,
            primary_key_columns.len(),
            InvariantKey::MAX_COLUMNS,
        );

        let target_columns = metadata.target_columns.clone();
        let filtering_columns: Arc<[_]> = metadata.nonpk_filtering_columns().cloned().collect();

        let is_alternator = KeyspaceIdentifier::from(&metadata.keyspace_name).is_alternator();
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
        let table_columns = Arc::new(merge_table_columns(
            &metadata,
            &filtering_columns,
            real_columns
                .iter()
                .map(|(name, typ)| (name.clone(), typ.clone())),
            is_alternator,
        ));
        let alternator_decode_types = alternator_decode_types(
            nonpk_partition_key_columns
                .iter()
                .chain(filtering_columns.iter()),
            &metadata,
            &real_columns,
        );
        let st_range_scan = db_driver.prepare_range_scan(&session, &metadata).await?;

        let st_fetch_vector = db_driver.prepare_fetch_vector(&session, &metadata).await?;

        Ok(Self {
            primary_key_columns,
            nonpk_partition_key_columns,
            target_columns,
            filtering_columns,
            table_columns,
            alternator_decode_types,
            st_range_scan,
            st_fetch_vector,
            db_driver,
            db_session,
            kind: metadata.kind.clone(),
        })
    }

    fn get_table_columns(&self) -> GetTableColumnsR {
        self.table_columns.clone()
    }

    async fn fetch_vectors(
        &self,
        keys: Vec<PrimaryKey>,
        fetch_permits: Arc<Semaphore>,
    ) -> anyhow::Result<Vec<Option<Vector>>> {
        let session = self
            .db_session
            .current()
            .ok_or_else(|| anyhow!("fetch_vectors: index dead"))?
            .ok_or_else(|| anyhow!("fetch_vectors: no active session"))?;

        let requested = keys.len();
        let mut failures = 0;
        let mut last_err = None;

        let vectors: Vec<Option<Vector>> = futures::stream::iter(keys)
            .map(|key| {
                let session = session.clone();
                let permits = Arc::clone(&fetch_permits);
                async move {
                    let _permit = permits
                        .acquire_owned()
                        .await
                        .context("fetch_vectors: permit semaphore closed")?;
                    self.fetch_vector(session, key).await
                }
            })
            .buffered(concurrency_limit())
            .map(|result| match result {
                Ok(vector) => vector,
                Err(err) => {
                    failures += 1;
                    last_err = Some(err);
                    None
                }
            })
            .collect()
            .await;

        if failures == requested {
            return Err(last_err.unwrap())
                .with_context(|| format!("fetch_vectors: all {requested} point reads failed"));
        }

        Ok(vectors)
    }

    async fn fetch_vector(
        &self,
        session: T::Session,
        key: PrimaryKey,
    ) -> anyhow::Result<Option<Vector>> {
        self.db_driver
            .execute_fetch_vector(&session, &self.st_fetch_vector, &key)
            .await
    }

    async fn preform_range_scan(&self, begin: Token, end: Token) -> RangeScanResult {
        let mut range_scan = self.range_scan_stream(begin, end).await;
        let mut retry_timeout = START_RETRY_TIMEOUT;
        while let Err(err) = &range_scan {
            if err.downcast_ref::<NonRetryable>().is_some() {
                error!(
                    "Non-retryable error during scan of the range ({begin:?}, {end:?}): {err:#}"
                );
                break;
            }
            warn!(
                "Retryable error during scan of the range ({begin:?}, {end:?}): {err:#}, retrying"
            );
            tokio::time::sleep(retry_timeout).await;
            range_scan = self.range_scan_stream(begin, end).await;

            // We exponentially increase the timeout in case of repeating errors
            // to decrease the amount of failed connection retries until a limit
            // is reached
            if retry_timeout < RETRY_TIMEOUT_LIMIT {
                retry_timeout *= INCREASE_RATE;
            }
        }
        range_scan
    }

    /// The initial full scan of embeddings stored in a ScyllaDB table. It scans concurrently using
    /// token ranges read from a rust driver. At first it prepares ranges, limits concurrent scans
    /// using semaphore, and runs each scan in separate concurrent task using cloned mpsc channel
    /// to send read embeddings into the pipeline.
    async fn initial_scan(
        self: Arc<Self>,
        tx_indexed_row: mpsc::Sender<(DbIndexedRow, ShippingLabel)>,
        db_fetch: mpsc::Sender<DbFetch>,
        completed_scan_length: Arc<AtomicU64>,
    ) -> anyhow::Result<()> {
        let ranges = self.fullscan_ranges().await?;
        let concurrency = self.nr_parallel_queries().await?;
        #[cfg(any(test, feature = "test-utils"))]
        let db_driver = self.db_driver.clone();
        scan_ranges(
            ranges,
            concurrency,
            async move |begin, end| {
                self.preform_range_scan(begin, end)
                    .await
                    .inspect_err(|err| {
                        error!("Error during scan of the range ({begin:?}, {end:?}): {err}",);
                    })
            },
            tx_indexed_row,
            db_fetch,
            completed_scan_length,
            #[cfg(any(test, feature = "test-utils"))]
            db_driver,
        )
        .await
    }

    async fn nr_shards_in_cluster(&self) -> anyhow::Result<NonZeroUsize> {
        Ok(self
            .db_session
            .wait_for_session()
            .await?
            .pipe(|session| self.db_driver.cluster(&session))
            .pipe(|cluster| self.db_driver.nr_shards(&cluster)))
    }

    // Parallel queries = (cores in cluster) * (smuge factor)
    async fn nr_parallel_queries(&self) -> anyhow::Result<NonZeroUsize> {
        const SMUGE_FACTOR: NonZeroUsize = NonZeroUsize::new(3).unwrap();
        Ok(self
            .nr_shards_in_cluster()
            .await?
            .checked_mul(SMUGE_FACTOR)
            .unwrap())
    }

    /// Creates an iterator over all tokens ranges available in a cluster. A token ring is taken
    /// from the rust driver as a list of tokens. A token range is build from a token pair
    /// (tokens[idx], tokens[idx+1]-1) to be able to use WHERE token >= ? AND token <= ? in CQL
    /// queries - the next token starts the new range. Additionally to the list of tokens taken
    /// from the token ring, the first item is the lowest possible token, and the last item is the
    /// highest possible token - for support the specific token range after the highest token to
    /// the lowest token. The highest possible token value is not decremented, because it doesn't
    /// start a new range.
    async fn fullscan_ranges(
        &self,
    ) -> anyhow::Result<impl Iterator<Item = (Token, Token)> + use<T>> {
        let cluster = self
            .db_session
            .wait_for_session()
            .await?
            .pipe(|session| self.db_driver.cluster(&session));

        const TOKEN_MAX: i64 = i64::MAX; // the highest possible token value in the ScyllaDB
        const TOKEN_MIN: i64 = -TOKEN_MAX; // the lowest possible token value in the ScyllaDB

        let tokens = iter::once(Token::new(TOKEN_MIN))
            .chain(self.db_driver.token_ring(&cluster))
            .collect_vec();
        Ok(tokens
            .into_iter()
            .circular_tuple_windows()
            .map(|(begin, end)| {
                if begin > end {
                    // this is the last token range
                    (begin, Token::new(TOKEN_MAX))
                } else {
                    // prepare a range without the last token
                    (begin, Token::new(end.value() - 1))
                }
            }))
    }

    async fn range_scan_stream(
        &self,
        begin: Token,
        end: Token,
    ) -> anyhow::Result<BoxStream<'static, anyhow::Result<DbIndexedRow>>> {
        // last values columns are value and writetime
        let columns_len_expected = self.primary_key_columns.len().get()
            + (self.target_columns.len().get()
                + self.nonpk_partition_key_columns.len()
                + self.filtering_columns.len())
                * 2;
        let target_columns_offset = self.primary_key_columns.len().get();
        let target_columns_len = self.target_columns.len();
        let kind = self.kind.clone();
        let alternator_decode_types = self.alternator_decode_types.clone();

        let session = self
            .db_session
            .wait_for_session()
            .await
            .context(NonRetryable)?;

        Ok(self
            .db_driver
            .execute_range_scan(&session, &self.st_range_scan, begin, end)
            .await?
            .map_ok(move |mut row| {
                if row.columns.len() != columns_len_expected {
                    error!(
                        "range_scan_stream: bad length of columns: {} != {}",
                        row.columns.len(),
                        columns_len_expected
                    );
                    return None;
                }

                let values = parse_values(
                    row.columns.drain(target_columns_offset..),
                    None,
                    target_columns_len,
                    &kind,
                    &alternator_decode_types,
                )
                .inspect_err(|err| error!("Error while parsing values: {err}"))
                .ok()?;

                let primary_key = parse_primary_key(row.columns)?;

                Some(DbIndexedRow {
                    primary_key,
                    operation: DbIndexedOperation::Upsert(values),
                })
            })
            .filter_map(|row| async move { row.transpose() })
            .boxed())
    }
}

/// Streams the rows of every range into `tx_indexed_row`, limiting the number of concurrently
/// scanned ranges to `concurrency`. Each row is tagged with a `ShippingLabel::fullscan` guard; a
/// range contributes its number of tokens to `completed_scan_length` once the pipeline has dropped
/// all of its guards. The future resolves only after every range has been acknowledged this way.
/// When range scan fails with an error, it will be repeated. Dropping the returned future aborts
/// in-flight range tasks.
async fn scan_ranges(
    ranges: impl IntoIterator<Item = (Token, Token)>,
    concurrency: NonZeroUsize,
    rows: impl AsyncFn(Token, Token) -> RangeScanResult,
    tx_indexed_row: mpsc::Sender<(DbIndexedRow, ShippingLabel)>,
    db_fetch: mpsc::Sender<DbFetch>,
    completed_scan_length: Arc<AtomicU64>,
    #[cfg(any(test, feature = "test-utils"))] db_driver: impl DbDriver,
) -> anyhow::Result<()> {
    let semaphore_capacity = concurrency.get();
    let semaphore = Arc::new(Semaphore::new(semaphore_capacity));
    let mut range_tasks = JoinSet::new();
    let mut ranges = ranges.into_iter();

    loop {
        let (begin, end) = if let Some(range) = ranges.next() {
            range
        } else {
            match range_tasks.join_next().await {
                None => break,
                Some(Err(err)) => {
                    error!("full scan range task failed: {err}");
                    continue;
                }
                Some(Ok(Some(range))) => range,
                Some(Ok(None)) => continue,
            }
        };

        let permit = Arc::clone(&semaphore).acquire_owned().await.unwrap();

        let length = range_length(begin, end);
        let range_rows = rows(begin, end).await?;
        let tx_indexed_row = tx_indexed_row.clone();
        let db_fetch = db_fetch.clone();
        let scan_length = completed_scan_length.clone();
        #[cfg(any(test, feature = "test-utils"))]
        let db_driver = db_driver.clone();
        range_tasks.spawn(async move {
            let (tx_in_progress_guard, mut rx_in_progress_guard) = mpsc::channel(1);
            let scan_result = range_rows
                .try_for_each(move |row| {
                    let tx_indexed_row = tx_indexed_row.clone();
                    let tx_in_progress_guard = tx_in_progress_guard.clone();
                    let db_fetch = db_fetch.clone();
                    #[cfg(any(test, feature = "test-utils"))]
                    let db_driver = db_driver.clone();
                    async move {
                        let Some(fetch_retry) = db_fetch.reserve_retry().await else {
                            debug!("Missing FetchRetry for index");
                            return Ok(());
                        };
                        let shipping_label = ShippingLabel::fullscan(
                            row.primary_key.clone(),
                            row.operation.timestamp(),
                            fetch_retry,
                            tx_in_progress_guard,
                        );

                        #[cfg(any(test, feature = "test-utils"))]
                        let shipping_label = shipping_label.pipe(|shipping_label| {
                            if let Some(in_progress_guard) =
                                db_driver.make_in_progress_guard(&row.primary_key)
                            {
                                shipping_label.with_in_progress_guard(in_progress_guard)
                            } else {
                                shipping_label
                            }
                        });

                        _ = tx_indexed_row.send((row, shipping_label)).await;
                        Ok(())
                    }
                })
                .await;
            // All rows of this range have been sent. Let the next range start now by dropping
            // the permit, then wait for their acknowledgements.
            drop(permit);

            // wait until all in-progress markers are dropped
            while rx_in_progress_guard.recv().await.is_some() {
                rx_in_progress_guard.len();
            }

            if let Err(err) = scan_result {
                warn!("retrying scan range because of: {err:#}");
                Some((begin, end))
            } else {
                scan_length.fetch_add(length, Ordering::Relaxed);
                None
            }
        });
    }

    Ok(())
}

fn range_length(begin: Token, end: Token) -> u64 {
    //Safety: end > begin, and the range fits into u64
    end.value().abs_diff(begin.value() - 1)
}

/// Builds the `table_columns` lookup Table::new() uses to size and type
/// in-memory column storage: the table's genuine, natively-typed CQL
/// columns (`real_columns`), plus synthesized types for Alternator's
/// virtual SearchSchema attributes (see
/// IndexMetadata::alternator_attribute_types) and, only for an Alternator
/// table, a raw-Blob entry for any other filtering column with no real
/// column (see Alternator's compute_extra_fc_attributes()) so it can still
/// be stored for projection/return purposes. Real columns win on any name
/// collision with a synthesized one.
///
/// For a CQL-native table (`is_alternator` false), a filtering column with
/// no real `real_columns` entry gets no entry here either: that's a
/// genuine misconfiguration (e.g. schema drift), and must still fail
/// through Table::new()'s "Column {name} not found in table columns"
/// check rather than be papered over.
pub(crate) fn merge_table_columns(
    metadata: &IndexMetadata,
    filtering_columns: &[ColumnName],
    real_columns: impl IntoIterator<Item = (ColumnName, NativeType)>,
    is_alternator: bool,
) -> HashMap<ColumnName, NativeType> {
    let real_columns: HashMap<ColumnName, NativeType> = real_columns.into_iter().collect();
    metadata
        .alternator_attribute_types
        .keys()
        .filter_map(|name| Some((name.clone(), metadata.alternator_native_type(name)?)))
        .chain(
            real_columns
                .iter()
                .map(|(name, typ)| (name.clone(), typ.clone())),
        )
        .chain(
            filtering_columns
                .iter()
                .filter(|name| {
                    is_alternator
                        && !metadata.alternator_attribute_types.contains_key(*name)
                        && !real_columns.contains_key(*name)
                })
                .map(|name| (name.clone(), NativeType::Blob)),
        )
        .collect()
}

/// Builds parse_values()'s alternator_decode_types parameter: for each of
/// `columns`, its NativeType from `metadata.alternator_native_type()` - or
/// None if `column` is a real table column, even if it also has a declared
/// Alternator type (see merge_table_columns(), which gives real columns the
/// same precedence for table_columns). A real column's raw value is
/// whatever the CQL driver decoded it as, never a tagged Alternator blob,
/// so it must never be run through parse_alternator_scalar().
pub(crate) fn alternator_decode_types<'a>(
    columns: impl IntoIterator<Item = &'a ColumnName>,
    metadata: &IndexMetadata,
    real_columns: &HashMap<ColumnName, NativeType>,
) -> Box<[Option<NativeType>]> {
    columns
        .into_iter()
        .map(|column| {
            if real_columns.contains_key(column) {
                None
            } else {
                metadata.alternator_native_type(column)
            }
        })
        .collect()
}

pub(crate) fn parse_values(
    columns: impl IntoIterator<Item = Option<DbValue>>,
    default_timestamp: Option<Timestamp>,
    target_columns_len: NonZeroUsize,
    kind: &IndexKind,
    alternator_decode_types: &[Option<NativeType>],
) -> anyhow::Result<NonemptyBox<Timestamped<DbIndexedValue>>> {
    let default_timestamp = default_timestamp.unwrap_or(Timestamp::MIN);
    let values = columns
        .into_iter()
        .chunks(2)
        .into_iter()
        .enumerate()
        .map(|(idx, mut chunk)| {
            let value = chunk.next().ok_or(anyhow!(
                "parse_values: unable to get column value from chunk"
            ))?;
            let value = if idx < target_columns_len.get() {
                // target columns
                if let Some(value) = value {
                    Some(parse_indexed_value(value, kind)?)
                } else {
                    None
                }
            } else {
                // filtering columns: a virtual Alternator attribute's raw
                // value is a tagged blob that needs decoding first.
                let native_type = alternator_decode_types
                    .get(idx - target_columns_len.get())
                    .cloned()
                    .flatten();
                let value = value
                    .map(|value| match (filtering_value(value)?, native_type) {
                        (CqlValue::Blob(bytes), Some(native_type)) => {
                            crate::alternator::parse_alternator_scalar(&bytes, &native_type)
                        }
                        (value, _) => Ok(value),
                    })
                    .transpose()?;
                value.map(DbIndexedValue::Filtering)
            };

            let timestamp = chunk
                .next()
                .ok_or(anyhow!(
                    "parse_values: unable to get timestamp value from chunk"
                ))?
                .map(|timestamp| {
                    if let DbValue::Value(CqlValue::BigInt(timestamp)) = timestamp {
                        Ok(Timestamp::from_micros(timestamp as u64))
                    } else {
                        bail!("parse_values: bad type of a writetime")
                    }
                })
                .transpose()?
                .unwrap_or(default_timestamp);

            Ok((timestamp, value))
        })
        .map_ok(|(timestamp, value)| Timestamped::new(timestamp, value))
        .collect::<anyhow::Result<Box<_>>>()?;
    if target_columns_len.get() > values.len() {
        bail!(
            "parse_values: target len ({target_columns_len}) is greater than values len ({values_len})",
            values_len = values.len()
        );
    }
    Ok(NonemptyBox::try_from(values).unwrap())
}

fn parse_primary_key(columns: impl IntoIterator<Item = Option<DbValue>>) -> Option<PrimaryKey> {
    columns
        .into_iter()
        .map(|value| match value {
            Some(DbValue::Value(value)) => Some(value),
            // A primary key column is never of a vector type.
            Some(DbValue::Vector(_)) => {
                debug!("parse_primary_key: unexpected vector primary key column");
                None
            }
            None => {
                debug!("parse_primary_key: missing a primary key column");
                None
            }
        })
        .collect::<Option<_>>()
}

fn filtering_value(value: DbValue) -> anyhow::Result<CqlValue> {
    match value {
        DbValue::Value(value) => Ok(value),
        DbValue::Vector(_) => {
            bail!("parse_values: unexpected vector value of a filtering column")
        }
    }
}

fn parse_indexed_value(value: DbValue, kind: &IndexKind) -> anyhow::Result<DbIndexedValue> {
    match kind {
        IndexKind::Vs(_) => match value {
            DbValue::Vector(vector) => Ok(DbIndexedValue::Vector(vector)),
            DbValue::Value(value) => Vector::try_from(value)
                .map_err(|err| anyhow!("parse_indexed_value: {err}"))
                .map(DbIndexedValue::Vector),
        },
        IndexKind::Fts(_) => match value {
            DbValue::Value(CqlValue::Text(s) | CqlValue::Ascii(s)) => {
                Ok(DbIndexedValue::Document(s))
            }
            other => {
                bail!("parse_indexed_value: expected text column, got {:?}", other);
            }
        },
        IndexKind::Pattern(_) => match value {
            DbValue::Value(CqlValue::Text(s) | CqlValue::Ascii(s)) => {
                Ok(DbIndexedValue::Document(s))
            }
            other => {
                bail!("parse_indexed_value: expected text column, got {:?}", other);
            }
        },
    }
}

fn concurrency_limit() -> usize {
    const RATIO: usize = 3;
    perf::num_workers().get() * RATIO
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::Connectivity;
    use crate::DbIndexPartitioning;
    use crate::Dimensions;
    use crate::ExpansionAdd;
    use crate::ExpansionSearch;
    use crate::IndexOptionsFts;
    use crate::IndexOptionsVs;
    use crate::Quantization;
    use crate::SpaceType;
    use crate::db_driver::tests::MockDbDriver;
    use crate::db_fetch::tests::mock_db_fetch;
    use futures::stream;
    use rstest::rstest;
    use std::assert_matches;
    use tokio::task;
    use uuid::Uuid;

    fn vs_kind() -> IndexKind {
        IndexKind::Vs(IndexOptionsVs {
            dimensions: Dimensions::from(NonZeroUsize::new(3).unwrap()),
            connectivity: Connectivity::default(),
            expansion_add: ExpansionAdd::default(),
            expansion_search: ExpansionSearch::default(),
            space_type: SpaceType::default(),
            quantization: Quantization::default(),
        })
    }

    fn fts_kind() -> IndexKind {
        IndexKind::Fts(IndexOptionsFts::default())
    }

    #[test]
    fn test_percentage_from_u64() {
        let percentage = Percentage::from(0);
        assert_eq!(percentage.get(), 0.0);
        let percentage = Percentage::from(u64::MAX / 2);
        assert_eq!(percentage.get(), 50.0);
        let percentage = Percentage::from(u64::MAX);
        assert_eq!(percentage.get(), 100.0);
    }

    #[test]
    fn test_progress_from_u64() {
        let progress = Progress::from(0);
        assert!(matches!(progress, Progress::InProgress(p) if p.get() == 0.0));
        let progress = Progress::from(u64::MAX / 2);
        assert!(matches!(progress, Progress::InProgress(p) if p.get() == 50.0));
        let progress = Progress::from(u64::MAX);
        assert!(matches!(progress, Progress::Done));
    }

    #[test]
    fn parse_indexed_value_vector_from_vector_column() {
        let column = DbValue::Vector(Vector::from(vec![1.0, 2.0, 3.0]));
        let result = parse_indexed_value(column, &vs_kind());
        assert_eq!(
            result.unwrap(),
            DbIndexedValue::Vector(Vector::from(vec![1.0, 2.0, 3.0]))
        );
    }

    #[test]
    fn parse_indexed_value_vector_from_alternator_blob() {
        // Tag 5 = ALTERNATOR_TYPE_FLOAT32VECTOR, followed by big-endian
        // floats: an Alternator embedding is still decoded from a blob.
        let mut tagged_vector = vec![5u8];
        tagged_vector.extend_from_slice(&1.0f32.to_be_bytes());
        tagged_vector.extend_from_slice(&2.0f32.to_be_bytes());

        let column = DbValue::Value(CqlValue::Blob(tagged_vector));
        let result = parse_indexed_value(column, &vs_kind());
        assert_eq!(
            result.unwrap(),
            DbIndexedValue::Vector(Vector::from(vec![1.0, 2.0]))
        );
    }

    #[test]
    fn parse_indexed_value_vector_rejects_invalid_type() {
        let column = DbValue::Value(CqlValue::Text("not a vector".to_string()));
        let result = parse_indexed_value(column, &vs_kind());
        assert!(result.is_err());
    }

    #[test]
    fn parse_indexed_value_fts_rejects_a_vector_column() {
        let column = DbValue::Vector(Vector::from(vec![1.0]));
        let result = parse_indexed_value(column, &fts_kind());
        assert!(result.is_err());
    }

    #[test]
    fn parse_indexed_value_fts_from_text() {
        let column = DbValue::Value(CqlValue::Text("hello world".to_string()));
        let result = parse_indexed_value(column, &fts_kind());
        assert_eq!(
            result.unwrap(),
            DbIndexedValue::Document("hello world".to_string())
        );
    }

    #[test]
    fn parse_indexed_value_fts_from_ascii() {
        let column = DbValue::Value(CqlValue::Ascii("ascii doc".to_string()));
        let result = parse_indexed_value(column, &fts_kind());
        assert_eq!(
            result.unwrap(),
            DbIndexedValue::Document("ascii doc".to_string())
        );
    }

    #[test]
    fn parse_indexed_value_fts_rejects_invalid_type() {
        let column = DbValue::Value(CqlValue::Int(42));
        let result = parse_indexed_value(column, &fts_kind());
        assert!(result.is_err());
    }

    #[test]
    fn parse_values_with_missing_timestamp() {
        let columns = vec![
            Some(DbValue::Vector(Vector::from(vec![1.0]))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
            Some(DbValue::Value(CqlValue::Int(1))),
            None, // missing timestamp
        ];

        let result = parse_values(
            columns.clone(),
            None,
            NonZeroUsize::new(1).unwrap(),
            &vs_kind(),
            &[],
        )
        .unwrap();
        let result = result.as_slice();
        assert_eq!(result.len(), 2);

        assert_eq!(
            result.first().unwrap().value().unwrap(),
            &DbIndexedValue::Vector(Vector::from(vec![1.0]))
        );
        assert_eq!(
            result.first().unwrap().timestamp(),
            Timestamp::from_micros(1234567890)
        );

        assert_eq!(
            result.get(1).unwrap().value().unwrap(),
            &DbIndexedValue::Filtering(CqlValue::Int(1))
        );
        assert_eq!(result.get(1).unwrap().timestamp(), Timestamp::MIN);

        let result = parse_values(
            columns.clone(),
            Some(Timestamp::from_millis(1)),
            NonZeroUsize::new(1).unwrap(),
            &vs_kind(),
            &[],
        )
        .unwrap();
        let result = result.as_slice();
        assert_eq!(
            result.get(1).unwrap().timestamp(),
            Timestamp::from_millis(1)
        );
    }

    #[test]
    fn parse_values_with_wrong_timestamp() {
        let columns = vec![
            Some(DbValue::Vector(Vector::from(vec![1.0]))),
            Some(DbValue::Value(CqlValue::Int(1234567890))),
        ];
        let result = parse_values(
            columns.clone(),
            None,
            NonZeroUsize::new(1).unwrap(),
            &vs_kind(),
            &[],
        );
        assert_matches!(
            result
                .unwrap_err()
                .to_string(),
                err if err.contains("bad type of a writetime")
        );
    }

    #[test]
    fn parse_values_with_wrong_value() {
        let columns = vec![
            Some(DbValue::Value(CqlValue::Int(1))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
        ];
        let result = parse_values(
            columns.clone(),
            None,
            NonZeroUsize::new(1).unwrap(),
            &vs_kind(),
            &[],
        );
        assert_matches!(
            result
                .unwrap_err()
                .to_string(),
                err if err.contains("unsupported CQL type")
        );
    }

    #[test]
    fn parse_values_with_wrong_columns_len() {
        // A dangling filtering column, with no writetime to pair it with.
        let columns = vec![
            Some(DbValue::Vector(Vector::from(vec![1.0]))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
            Some(DbValue::Value(CqlValue::Int(42))),
        ];
        let result = parse_values(
            columns.clone(),
            None,
            NonZeroUsize::new(1).unwrap(),
            &vs_kind(),
            &[],
        );
        assert_matches!(
            result
                .unwrap_err()
                .to_string(),
                err if err.contains("unable to get timestamp value from chunk")
        );
    }

    #[test]
    fn parse_values_with_wrong_target_len() {
        let columns = vec![
            Some(DbValue::Vector(Vector::from(vec![1.0]))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
            Some(DbValue::Vector(Vector::from(vec![2.0]))),
            Some(DbValue::Value(CqlValue::BigInt(1234567891))),
        ];
        let result = parse_values(
            columns.clone(),
            None,
            NonZeroUsize::new(3).unwrap(),
            &vs_kind(),
            &[],
        );
        assert_matches!(
            result
                .unwrap_err()
                .to_string(),
                err if err.contains("target len (3) is greater than values len (2)")
        );
    }

    #[test]
    fn parse_values_rejects_a_vector_filtering_column() {
        let columns = vec![
            Some(DbValue::Vector(Vector::from(vec![1.0]))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
            Some(DbValue::Vector(Vector::from(vec![2.0]))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
        ];
        let result = parse_values(
            columns,
            None,
            NonZeroUsize::new(1).unwrap(),
            &vs_kind(),
            &[],
        );
        assert_matches!(
            result.unwrap_err().to_string(),
            err if err.contains("unexpected vector value of a filtering column")
        );
    }

    #[test]
    fn parse_values_decodes_alternator_filtering_column() {
        // Tag 0 = ALTERNATOR_TYPE_S (string), per vector.rs.
        let mut tagged_name = vec![0u8];
        tagged_name.extend_from_slice(b"red");

        let columns = vec![
            Some(DbValue::Vector(Vector::from(vec![1.0]))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
            Some(DbValue::Value(CqlValue::Blob(tagged_name))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
        ];
        let result = parse_values(
            columns,
            None,
            NonZeroUsize::new(1).unwrap(),
            &vs_kind(),
            &[Some(NativeType::Text)],
        )
        .unwrap();
        let result = result.as_slice();
        assert_eq!(result.len(), 2);
        assert_eq!(
            result.get(1).unwrap().value().unwrap(),
            &DbIndexedValue::Filtering(CqlValue::Text("red".to_string()))
        );
    }

    #[test]
    fn parse_values_leaves_real_column_undecoded() {
        // alternator_decode_types has no entry (None) for this column,
        // because it's a real CQL column, not a virtual Alternator
        // attribute - its raw value must pass through unchanged.
        let columns = vec![
            Some(DbValue::Vector(Vector::from(vec![1.0]))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
            Some(DbValue::Value(CqlValue::Int(42))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
        ];
        let result = parse_values(
            columns,
            None,
            NonZeroUsize::new(1).unwrap(),
            &vs_kind(),
            &[None],
        )
        .unwrap();
        let result = result.as_slice();
        assert_eq!(
            result.get(1).unwrap().value().unwrap(),
            &DbIndexedValue::Filtering(CqlValue::Int(42))
        );
    }

    #[test]
    fn parse_values_rejects_mismatched_alternator_tag() {
        // Tag 1 = ALTERNATOR_TYPE_B (bytes), but the column is declared
        // "S" (Text) - parse_alternator_scalar() must reject this rather
        // than silently misinterpreting the payload.
        let columns = vec![
            Some(DbValue::Vector(Vector::from(vec![1.0]))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
            Some(DbValue::Value(CqlValue::Blob(vec![1u8, 0xDE, 0xAD]))),
            Some(DbValue::Value(CqlValue::BigInt(1234567890))),
        ];
        let result = parse_values(
            columns,
            None,
            NonZeroUsize::new(1).unwrap(),
            &vs_kind(),
            &[Some(NativeType::Text)],
        );
        assert!(result.is_err());
    }

    fn metadata_with_alternator_types(
        types: impl IntoIterator<Item = (&'static str, NativeType)>,
    ) -> IndexMetadata {
        IndexMetadata {
            keyspace_name: "ks".into(),
            index_name: "idx".into(),
            table_name: "tbl".into(),
            primary_key_columns: NonemptyArc::new(["pk"]).unwrap(),
            partition_key_count: NonZeroUsize::new(1).unwrap(),
            target_columns: NonemptyArc::new(["embedding"]).unwrap(),
            partitioning: DbIndexPartitioning::Global,
            filtering_columns: Arc::new([]),
            alternator_attribute_types: Arc::new(
                types
                    .into_iter()
                    .map(|(name, typ)| (ColumnName::from(name), typ))
                    .collect(),
            ),
            version: Uuid::new_v4().into(),
            kind: vs_kind(),
        }
    }

    #[test]
    fn merge_table_columns_cql_missing_filtering_column_is_not_papered_over() {
        // A filtering column with no real table_columns entry, on a
        // CQL-native table (is_alternator = false), is a genuine
        // misconfiguration (e.g. schema drift) - it must NOT get a
        // synthesized entry, so Table::new() still rejects it with
        // "Column {name} not found in table columns" instead of silently
        // treating it as an opaque, always-empty Blob column.
        let metadata = metadata_with_alternator_types([]);
        let table_columns =
            merge_table_columns(&metadata, &["missing".into()], std::iter::empty(), false);
        assert!(!table_columns.contains_key(&ColumnName::from("missing")));
    }

    #[test]
    fn merge_table_columns_alternator_untyped_filtering_column_gets_blob() {
        // Same missing-column scenario, but on an Alternator table: a
        // filtering column added purely for a Projection's sake (no
        // declared type) must still get a table_columns entry, as a raw
        // Blob, so Table::new() can store it.
        let metadata = metadata_with_alternator_types([]);
        let table_columns =
            merge_table_columns(&metadata, &["photo".into()], std::iter::empty(), true);
        assert_eq!(
            table_columns.get(&ColumnName::from("photo")),
            Some(&NativeType::Blob)
        );
    }

    #[test]
    fn merge_table_columns_real_column_wins_over_synthesized_type() {
        // "color" is both a declared SearchSchema attribute (typed "S")
        // and a genuine real column in the table - the real column's type
        // must win.
        let metadata = metadata_with_alternator_types([("color", NativeType::Text)]);
        let table_columns = merge_table_columns(
            &metadata,
            &["color".into()],
            [(ColumnName::from("color"), NativeType::Ascii)],
            true,
        );
        assert_eq!(
            table_columns.get(&ColumnName::from("color")),
            Some(&NativeType::Ascii)
        );
    }

    #[test]
    fn alternator_decode_types_excludes_real_columns() {
        // "color" is both a declared SearchSchema attribute (typed "S") and
        // a genuine real column in the table (e.g. it's also the base
        // table's own hash key). Its raw value is whatever the CQL driver
        // decoded it as, not a tagged Alternator blob, so it must not be
        // run through parse_alternator_scalar() - unlike merge_table_columns()
        // above, which only decides the *storage* type, this decides
        // whether parse_values() attempts to decode the value at all.
        let metadata = metadata_with_alternator_types([
            ("color", NativeType::Text),
            ("size", NativeType::Decimal),
        ]);
        let real_columns = HashMap::from([(ColumnName::from("color"), NativeType::Blob)]);
        let decode_types = alternator_decode_types(
            [&ColumnName::from("color"), &ColumnName::from("size")],
            &metadata,
            &real_columns,
        );
        assert_eq!(&*decode_types, &[None, Some(NativeType::Decimal)]);
    }

    type Rx = mpsc::Receiver<(DbIndexedRow, ShippingLabel)>;

    fn row(i: i64) -> DbIndexedRow {
        DbIndexedRow {
            primary_key: PrimaryKey::from(vec![CqlValue::Int(i as i32)]),
            operation: DbIndexedOperation::Delete(Timestamp::from_millis(0)),
        }
    }

    fn token_range(begin: i64, end: i64) -> (Token, Token) {
        (Token::new(begin), Token::new(end))
    }

    fn single_token_ranges(count: usize) -> impl Iterator<Item = (Token, Token)> {
        (0..count as i64).map(|i| token_range(i, i))
    }

    fn single_row_range(begin: Token) -> RangeScanResult {
        Ok(stream::iter([Ok(row(begin.value()))]).boxed())
    }

    fn concurrency(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    fn spawn_consumer_acking_immediately(mut rx: Rx) -> task::JoinHandle<usize> {
        tokio::spawn(async move {
            let mut received = 0;
            while let Some((_row, guard)) = rx.recv().await {
                drop(guard);
                received += 1;
            }
            received
        })
    }

    /// Keeps every row unacknowledged: the next ranges must still be scanned, since a range
    /// releases its permit once its rows are sent, not once they are acknowledged. If a range held
    /// its permit until the acknowledgement, the `AsyncInProgress` guards of the next ranges would
    /// never arrive and the test would fail on the timeout.
    #[rstest]
    #[timeout(Duration::from_secs(5))]
    #[tokio::test]
    async fn opens_next_ranges_while_rows_of_open_ranges_are_unacknowledged() {
        const RANGES: usize = 8;
        let (tx, mut rx) = mpsc::channel(1);
        let (tx_fetch, _) = mock_db_fetch(100);
        let completed = Arc::new(AtomicU64::new(0));
        tokio::spawn(scan_ranges(
            single_token_ranges(RANGES),
            concurrency(2),
            async |begin, _| single_row_range(begin),
            tx,
            tx_fetch,
            Arc::clone(&completed),
            MockDbDriver,
        ));

        let mut unacknowledged = Vec::new();
        for _ in 0..RANGES {
            let (_row, shipping_label) = rx.recv().await.unwrap();
            unacknowledged.push(shipping_label);
        }

        assert_eq!(unacknowledged.len(), RANGES);
        // No row has been acknowledged yet, so no range contributes to the progress.
        assert_eq!(completed.load(Ordering::Relaxed), 0);
    }

    #[rstest]
    #[timeout(Duration::from_secs(5))]
    #[tokio::test]
    async fn progress_reaches_sum_of_range_lengths_once_rows_are_acknowledged() {
        let ranges = [
            token_range(0, 9),
            token_range(10, 29),
            token_range(30, 59),
            token_range(60, 99),
            token_range(100, 149),
        ];
        let (tx, rx) = mpsc::channel(1);
        let (tx_fetch, _) = mock_db_fetch(100);
        let completed = Arc::new(AtomicU64::new(0));
        let consumer = spawn_consumer_acking_immediately(rx);

        scan_ranges(
            ranges,
            concurrency(2),
            async |begin, _| single_row_range(begin),
            tx,
            tx_fetch,
            Arc::clone(&completed),
            MockDbDriver,
        )
        .await
        .unwrap();

        assert_eq!(consumer.await.unwrap(), ranges.len());
        assert_eq!(completed.load(Ordering::Relaxed), 10 + 20 + 30 + 40 + 50);
    }

    #[rstest]
    #[timeout(Duration::from_secs(5))]
    #[tokio::test]
    async fn range_failing_to_open_fails_the_scan() {
        let (tx, rx) = mpsc::channel(1);
        let (tx_fetch, _) = mock_db_fetch(100);
        let consumer = spawn_consumer_acking_immediately(rx);

        let result = scan_ranges(
            single_token_ranges(3),
            concurrency(1),
            async |begin, _| {
                if begin.value() == 1 {
                    Err(anyhow!("range unavailable"))
                } else {
                    single_row_range(begin)
                }
            },
            tx,
            tx_fetch,
            Arc::new(AtomicU64::new(0)),
            MockDbDriver,
        )
        .await;

        assert!(result.is_err());
        assert_eq!(consumer.await.unwrap(), 1);
    }

    #[rstest]
    #[case::single_token(token_range(7, 7), 1)]
    #[case::positive(token_range(0, 9), 10)]
    #[case::negative(token_range(-10, -1), 10)]
    #[case::whole_ring(token_range(-i64::MAX, i64::MAX), u64::MAX)]
    fn range_length_counts_tokens_including_both_ends(
        #[case] (begin, end): (Token, Token),
        #[case] expected: u64,
    ) {
        assert_eq!(range_length(begin, end), expected);
    }
}
