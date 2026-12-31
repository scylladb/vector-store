/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::Analyzer;
use crate::AsyncInProgress;
use crate::CaseSensitive;
use crate::ColumnName;
use crate::Config;
use crate::Connectivity;
use crate::Credentials;
use crate::DbCustomIndex;
use crate::DbDriver;
use crate::DbIndexKind;
use crate::DbIndexPartitioning;
use crate::DbIndexedRow;
use crate::DbUnsupportedIndex;
use crate::Dimensions;
use crate::ExpansionAdd;
use crate::ExpansionSearch;
use crate::IndexMetadata;
use crate::IndexName;
use crate::IndexOptionsFts;
use crate::IndexOptionsPattern;
use crate::IndexVersion;
use crate::KeyspaceName;
use crate::Metrics;
use crate::NonemptyArc;
use crate::NonemptyIteratorExt;
use crate::Positions;
use crate::Quantization;
use crate::SpaceType;
use crate::TableName;
use crate::config_manager::credentials_changes;
use crate::config_manager::mask_username;
use crate::config_manager::mask_username_in;
use crate::cql_types;
use crate::db_driver::DbIndexInfo;
use crate::db_index;
use crate::db_index::DbIndex;
use crate::internals::Internals;
use crate::internals::InternalsExt;
use crate::node_state::Event;
use crate::node_state::NodeState;
use crate::node_state::NodeStateExt;
use crate::perf;
use anyhow::Context;
use anyhow::anyhow;
use anyhow::bail;
use futures::TryStreamExt;
use itertools::Either;
use itertools::Itertools;
use regex::Regex;
use scylla::cluster::metadata::ColumnType;
use scylla::cluster::metadata::NativeType;
use std::collections::BTreeMap;
use std::convert::identity;
use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::time::interval;
use tracing::Instrument;
use tracing::debug;
use tracing::error;
use tracing::error_span;
use tracing::info;
use tracing::trace;
use tracing::warn;
use uuid::Uuid;

type GetDbIndexR = anyhow::Result<(
    mpsc::Sender<DbIndex>,
    mpsc::Receiver<(DbIndexedRow, AsyncInProgress)>,
)>;
pub(crate) type LatestSchemaVersionR = anyhow::Result<Uuid>;
type GetIndexesR = anyhow::Result<(Vec<DbCustomIndex>, Vec<DbUnsupportedIndex>)>;
type GetIndexVersionR = anyhow::Result<Option<IndexVersion>>;
type GetIndexTargetDimensionsR = anyhow::Result<Option<Dimensions>>;
type GetVsIndexParamsR = anyhow::Result<
    Option<(
        Connectivity,
        ExpansionAdd,
        ExpansionSearch,
        SpaceType,
        Quantization,
    )>,
>;
type GetFtsIndexParamsR = anyhow::Result<Option<IndexOptionsFts>>;
type GetPatternIndexParamsR = anyhow::Result<Option<IndexOptionsPattern>>;
type IsValidIndexR = bool;
type IsValidSchemaR = bool;

const RECONNECT_TIMEOUT: Duration = Duration::from_secs(1);

pub(crate) enum Db {
    GetDbIndex {
        metadata: IndexMetadata,
        tx: oneshot::Sender<GetDbIndexR>,
    },

    LatestSchemaVersion {
        tx: oneshot::Sender<LatestSchemaVersionR>,
    },

    GetIndexes {
        tx: oneshot::Sender<GetIndexesR>,
    },

    GetIndexVersion {
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
        tx: oneshot::Sender<GetIndexVersionR>,
    },

    GetIndexTargetDimensions {
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
        target_column: ColumnName,
        tx: oneshot::Sender<GetIndexTargetDimensionsR>,
    },

    GetVsIndexParams {
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
        tx: oneshot::Sender<GetVsIndexParamsR>,
    },

    GetFtsIndexParams {
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
        tx: oneshot::Sender<GetFtsIndexParamsR>,
    },

    GetPatternIndexParams {
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
        tx: oneshot::Sender<GetPatternIndexParamsR>,
    },

    // The vector-store reads some schema metadata from system tables directly, because they are
    // not available from a rust driver, and it reads some other schema metadata from the rust
    // driver, so there must be an agreement between data read directly from a db and a driver.
    // This message checks if index metadata are aligned between a vector-store and a rust driver.
    IsValidIndex {
        metadata: IndexMetadata,
        tx: oneshot::Sender<IsValidIndexR>,
    },

    // Schema changes are concurrently processed and a vector-store uses system tables which are
    // in LocalStrategy, so we need to check if the latest schema_version didn't change and
    // is agreed between all nodes in a cluster.
    IsValidSchema {
        schema_version: Uuid,
        tx: oneshot::Sender<IsValidSchemaR>,
    },
}

pub(crate) trait DbExt {
    async fn get_db_index(&self, metadata: IndexMetadata) -> GetDbIndexR;

    async fn latest_schema_version(&self) -> LatestSchemaVersionR;

    async fn get_indexes(&self) -> GetIndexesR;

    async fn get_index_version(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetIndexVersionR;

    async fn get_index_target_dimensions(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
        target_column: ColumnName,
    ) -> GetIndexTargetDimensionsR;

    async fn get_vs_index_params(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetVsIndexParamsR;

    async fn get_fts_index_params(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetFtsIndexParamsR;

    async fn get_pattern_index_params(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetPatternIndexParamsR;

    async fn is_valid_index(&self, metadata: IndexMetadata) -> IsValidIndexR;

    async fn is_valid_schema(&self, schema_version: Uuid) -> IsValidSchemaR;
}

impl DbExt for mpsc::Sender<Db> {
    async fn get_db_index(&self, metadata: IndexMetadata) -> GetDbIndexR {
        let (tx, rx) = oneshot::channel();
        self.send(Db::GetDbIndex { metadata, tx }).await?;
        rx.await?
    }

    async fn latest_schema_version(&self) -> LatestSchemaVersionR {
        let (tx, rx) = oneshot::channel();
        self.send(Db::LatestSchemaVersion { tx }).await?;
        rx.await?
    }

    async fn get_indexes(&self) -> GetIndexesR {
        let (tx, rx) = oneshot::channel();
        self.send(Db::GetIndexes { tx }).await?;
        rx.await?
    }

    async fn get_index_version(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetIndexVersionR {
        let (tx, rx) = oneshot::channel();
        self.send(Db::GetIndexVersion {
            keyspace,
            table,
            index,
            tx,
        })
        .await?;
        rx.await?
    }

    async fn get_index_target_dimensions(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
        target_column: ColumnName,
    ) -> GetIndexTargetDimensionsR {
        let (tx, rx) = oneshot::channel();
        self.send(Db::GetIndexTargetDimensions {
            keyspace,
            table,
            index,
            target_column,
            tx,
        })
        .await?;
        rx.await?
    }

    async fn get_vs_index_params(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetVsIndexParamsR {
        let (tx, rx) = oneshot::channel();
        self.send(Db::GetVsIndexParams {
            keyspace,
            table,
            index,
            tx,
        })
        .await?;
        rx.await?
    }

    async fn get_fts_index_params(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetFtsIndexParamsR {
        let (tx, rx) = oneshot::channel();
        self.send(Db::GetFtsIndexParams {
            keyspace,
            table,
            index,
            tx,
        })
        .await?;
        rx.await?
    }

    async fn get_pattern_index_params(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetPatternIndexParamsR {
        let (tx, rx) = oneshot::channel();
        self.send(Db::GetPatternIndexParams {
            keyspace,
            table,
            index,
            tx,
        })
        .await?;
        rx.await?
    }

    async fn is_valid_index(&self, metadata: IndexMetadata) -> IsValidIndexR {
        let (tx, rx) = oneshot::channel();
        self.send(Db::IsValidIndex { metadata, tx })
            .await
            .expect("DbExt::is_valid_index: internal actor should receive request");
        rx.await
            .expect("DbExt::is_valid_index: internal actor should send response")
    }

    async fn is_valid_schema(&self, schema_version: Uuid) -> IsValidSchemaR {
        let (tx, rx) = oneshot::channel();
        self.send(Db::IsValidSchema { schema_version, tx })
            .await
            .expect("DbExt::is_valid_schema: internal actor should receive request");
        rx.await
            .expect("DbExt::is_valid_schema: internal actor should send response")
    }
}

pub(crate) async fn new<T: DbDriver>(
    node_state: mpsc::Sender<NodeState>,
    internals: mpsc::Sender<Internals>,
    mut config_rx: watch::Receiver<Arc<Config>>,
    db_driver: T,
    metrics: Arc<Metrics>,
) -> anyhow::Result<mpsc::Sender<Db>> {
    let (tx, mut rx) = mpsc::channel(perf::channel_size().into());
    tokio::spawn(
        async move {
            let mut config = config_rx.borrow().clone();
            let mut reconnect_timer = interval(RECONNECT_TIMEOUT);
            reconnect_timer.tick().await; // Consume the first immediate tick

            // Notification for CDC errors
            let cdc_error_notify = Arc::new(Notify::new());

            // Use watch channel to share session, starting with None
            let (session_tx, session_rx) = watch::channel(None);
            let mut statements: Option<Arc<Statements<T>>> = None;

            loop {
                tokio::select! {
                    // Reconnection timer - attempt connection if needed
                    _ = reconnect_timer.tick() => {
                        if session_rx.borrow().is_none() {
                            match create_session(
                                config.clone(),
                                db_driver.clone(),
                                &node_state
                            ).await {
                                Ok(session) => {
                                    let user = CqlUser(config.credentials.as_ref());
                                    if statements.is_none() {
                                        let new_statements = Statements::new(
                                            session.clone(),
                                            config_rx.clone(),
                                            db_driver.clone(),
                                            session_rx.clone(),
                                            metrics.clone()
                                        )
                                        .await;
                                        statements = match new_statements {
                                            Ok(statements) => Some(Arc::new(statements)),
                                            Err(err) => {
                                                error!(
                                                    "Failed to prepare statements on ScyllaDB at {}, {user}: {}",
                                                    config.scylladb_uri,
                                                    user.describe_error(&err)
                                                );
                                                continue;
                                            }
                                        };
                                    }
                                    node_state.send_event(Event::ConnectedToDb).await;
                                    internals.create_session(Some(Box::new(session.clone()))).await;
                                    session_tx.send(Some(session)).ok();
                                    info!("Connected to ScyllaDB at {}, {user}", config.scylladb_uri);
                                }
                                Err(e) => {
                                    let user = CqlUser(config.credentials.as_ref());
                                    error!(
                                        "Failed to connect to ScyllaDB at {}, {user}, retrying in {}s: {}",
                                        config.scylladb_uri,
                                        RECONNECT_TIMEOUT.as_secs(),
                                        user.describe_error(&e)
                                    );
                                    internals.create_session(None).await;
                                }
                            }
                        }
                    }

                    _ = cdc_error_notify.notified() => {
                        warn!("CDC error notification received, cancelling the current ScyllaDB connection...");
                        // Cancel existing session and let reconnection timer handle it
                        session_tx.send(None).ok();
                        internals.create_session(None).await;
                    }

                    // Config changes - check if URI/credentials changed
                    result = config_rx.changed() => {
                        if result.is_ok() {
                            let new_config = config_rx.borrow_and_update().clone();

                            let reconnect_reasons = reconnect_reasons(&config, &new_config);

                            if !reconnect_reasons.is_empty() {
                                warn!(
                                    "ScyllaDB session configuration changed ({}), will reconnect...",
                                    reconnect_reasons.join(", ")
                                );
                                config = new_config;

                                // Cancel existing session and let reconnection timer handle it
                                session_tx.send(None).ok();
                                internals.create_session(None).await;
                                info!("Session canceled, reconnection will occur on next timer tick");
                            }
                        }
                    }

                    // Process incoming messages
                    msg = rx.recv() => {
                        match msg {
                            None => {
                                // Channel closed, exit loop
                                break;
                            }
                            Some(msg) => {
                                if let Some(ref stmts) = statements {
                                    if session_rx.borrow().is_some() {
                                        tokio::spawn(process(stmts.clone(), msg, node_state.clone(), internals.clone(), cdc_error_notify.clone())
                                            .instrument(error_span!("db-process")));
                                    } else {
                                        warn!("Received message but no valid session");
                                        respond_with_error(msg, anyhow::anyhow!("No active database session"));
                                    }
                                } else {
                                    warn!("Received message during initialization");
                                    respond_with_error(msg, anyhow::anyhow!("Database not yet initialized"));
                                }
                            }
                        }
                    }
                }
            }
        }
        .instrument(error_span!("db")),
    );
    Ok(tx)
}

fn respond_with_error(msg: Db, error: anyhow::Error) {
    match msg {
        Db::GetDbIndex { tx, .. } => {
            let _ = tx.send(Err(error));
        }
        Db::LatestSchemaVersion { tx } => {
            let _ = tx.send(Err(error));
        }
        Db::GetIndexes { tx } => {
            let _ = tx.send(Err(error));
        }
        Db::GetIndexVersion { tx, .. } => {
            let _ = tx.send(Err(error));
        }
        Db::GetIndexTargetDimensions { tx, .. } => {
            let _ = tx.send(Err(error));
        }
        Db::GetVsIndexParams { tx, .. } => {
            let _ = tx.send(Err(error));
        }
        Db::GetFtsIndexParams { tx, .. } => {
            let _ = tx.send(Err(error));
        }
        Db::GetPatternIndexParams { tx, .. } => {
            let _ = tx.send(Err(error));
        }
        Db::IsValidIndex { tx, .. } => {
            let _ = tx.send(false);
        }
        Db::IsValidSchema { tx, .. } => {
            let _ = tx.send(false);
        }
    }
}

async fn process<T: DbDriver>(
    statements: Arc<Statements<T>>,
    msg: Db,
    node_state: mpsc::Sender<NodeState>,
    internals: mpsc::Sender<Internals>,
    cdc_error_notify: Arc<Notify>,
) {
    match msg {
        Db::GetDbIndex { metadata, tx } => tx
            .send(
                statements
                    .get_db_index(metadata, node_state.clone(), internals, cdc_error_notify)
                    .await,
            )
            .unwrap_or_else(|_| trace!("process: Db::GetDbIndex: unable to send response")),

        Db::LatestSchemaVersion { tx } => tx
            .send(statements.latest_schema_version().await)
            .unwrap_or_else(|_| {
                trace!("process: Db::LatestSchemaVersion: unable to send response")
            }),

        Db::GetIndexes { tx } => tx
            .send(statements.get_indexes().await)
            .unwrap_or_else(|_| trace!("process: Db::GetIndexes: unable to send response")),

        Db::GetIndexVersion {
            keyspace,
            table,
            index,
            tx,
        } => tx
            .send(statements.get_index_version(keyspace, table, index).await)
            .unwrap_or_else(|_| trace!("process: Db::GetIndexVersion: unable to send response")),

        Db::GetIndexTargetDimensions {
            keyspace,
            table,
            index,
            target_column,
            tx,
        } => tx
            .send(
                statements
                    .get_index_target_dimensions(keyspace, table, index, target_column)
                    .await,
            )
            .unwrap_or_else(|_| {
                trace!("process: Db::GetIndexTargetDimensions: unable to send response")
            }),

        Db::GetVsIndexParams {
            keyspace,
            table,
            index,
            tx,
        } => tx
            .send(statements.get_vs_index_params(keyspace, table, index).await)
            .unwrap_or_else(|_| trace!("process: Db::GetVsIndexParams: unable to send response")),

        Db::GetFtsIndexParams {
            keyspace,
            table,
            index,
            tx,
        } => tx
            .send(
                statements
                    .get_fts_index_params(keyspace, table, index)
                    .await,
            )
            .unwrap_or_else(|_| trace!("process: Db::GetFtsIndexParams: unable to send response")),

        Db::GetPatternIndexParams {
            keyspace,
            table,
            index,
            tx,
        } => tx
            .send(
                statements
                    .get_pattern_index_params(keyspace, table, index)
                    .await,
            )
            .unwrap_or_else(|_| {
                trace!("process: Db::GetPatternIndexParams: unable to send response")
            }),

        Db::IsValidIndex { metadata, tx } => tx
            .send(statements.is_valid_index(metadata).await)
            .unwrap_or_else(|_| trace!("process: Db::IsValidIndex: unable to send response")),

        Db::IsValidSchema { schema_version, tx } => tx
            .send(statements.is_valid_schema(schema_version).await)
            .unwrap_or_else(|_| trace!("process: Db::IsValidSchema: unable to send response")),
    }
}

/// Parses a single value of an index `options` map, falling back to its default
/// when the option is absent or carries an unsupported value.
fn parse_index_option<T: FromStr + Default>(options: &BTreeMap<String, String>, name: &str) -> T {
    let Some(value) = options.get(name) else {
        return T::default();
    };
    value.parse().unwrap_or_else(|_| {
        warn!("unsupported value '{value}' of the index option '{name}', using the default");
        T::default()
    })
}

fn reconnect_reasons(old_config: &Config, new_config: &Config) -> Vec<&'static str> {
    let mut reasons = Vec::new();

    if new_config.scylladb_uri != old_config.scylladb_uri {
        reasons.push("ScyllaDB URI");
    }
    if !credentials_changes(
        old_config.credentials.as_ref(),
        new_config.credentials.as_ref(),
    )
    .is_empty()
    {
        reasons.push("ScyllaDB credentials");
    }
    if new_config.cql_connection_timeout != old_config.cql_connection_timeout {
        reasons.push("CQL connection timeout");
    }
    if new_config.cql_keepalive_interval != old_config.cql_keepalive_interval {
        reasons.push("CQL keepalive interval");
    }
    if new_config.cql_keepalive_timeout != old_config.cql_keepalive_timeout {
        reasons.push("CQL keepalive timeout");
    }
    if new_config.cql_tcp_keepalive_interval != old_config.cql_tcp_keepalive_interval {
        reasons.push("CQL TCP keepalive interval");
    }
    if new_config.cql_uri_translation_map != old_config.cql_uri_translation_map {
        reasons.push("CQL URI translation map");
    }
    if new_config.cql_preferred_datacenter != old_config.cql_preferred_datacenter {
        reasons.push("CQL preferred datacenter");
    }
    if new_config.cql_preferred_rack != old_config.cql_preferred_rack {
        reasons.push("CQL preferred rack");
    }

    reasons
}

/// Describes, for log messages, the username a ScyllaDB session is configured with. When
/// authentication fails, this is the first thing support needs to know. It is the configured
/// username, not proof that ScyllaDB checked it: a server without authentication accepts the
/// session without asking for credentials. The username is masked, and the password is never
/// included.
struct CqlUser<'a>(Option<&'a Credentials>);

impl CqlUser<'_> {
    fn username(&self) -> Option<&str> {
        self.0.and_then(|creds| creds.username.as_deref())
    }

    /// Formats, for the log, the error that setting up a session failed with. ScyllaDB names the
    /// role in some of its errors ("<name> is not permitted to log in"), which would put the full
    /// name in the log next to the masked one, so the username is masked in the error text too.
    fn describe_error(&self, error: &anyhow::Error) -> String {
        mask_username_in(&error_chain(error), self.username())
    }
}

impl std::fmt::Display for CqlUser<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.username() {
            Some(username) => write!(f, "configured username {:?}", mask_username(username)),
            None => write!(f, "no username configured"),
        }
    }
}

/// Formats an error with its causes, like `{:#}` does, but leaves out a cause whose text is
/// already there. The ScyllaDB driver's errors repeat the text of their cause in their own, so
/// `{:#}` prints one server message several times.
fn error_chain(error: &anyhow::Error) -> String {
    error
        .chain()
        .map(ToString::to_string)
        .fold(String::new(), |text, cause| {
            if text.is_empty() {
                cause
            } else if text.contains(&cause) {
                text
            } else {
                format!("{text}: {cause}")
            }
        })
}

struct Statements<T: DbDriver> {
    config_rx: watch::Receiver<Arc<Config>>,
    db_driver: T,
    session_rx: watch::Receiver<Option<T::Session>>,
    metrics: Arc<Metrics>,
    st_latest_schema_version: T::Statement,
    st_get_indexes: T::Statement,
    st_get_index_target_type: T::Statement,
    st_get_index_options: T::Statement,
    re_get_index_target_dimensions: Regex,
}

async fn create_session<T: DbDriver>(
    config: Arc<Config>,
    db_driver: T,
    node_state: &mpsc::Sender<NodeState>,
) -> anyhow::Result<T::Session> {
    node_state.send_event(Event::ConnectingToDb).await;
    db_driver.connect(config).await
}

impl<T: DbDriver> Statements<T> {
    async fn new(
        session: T::Session,
        config_rx: watch::Receiver<Arc<Config>>,
        db_driver: T,
        session_rx: watch::Receiver<Option<T::Session>>,
        metrics: Arc<Metrics>,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            config_rx,
            metrics,

            st_latest_schema_version: db_driver.prepare_latest_schema_version(&session).await?,

            st_get_indexes: db_driver.prepare_get_indexes(&session).await?,

            st_get_index_target_type: db_driver.prepare_get_index_target_type(&session).await?,

            st_get_index_options: db_driver.prepare_get_index_options(&session).await?,

            re_get_index_target_dimensions: Regex::new(Self::RE_GET_INDEX_TARGET_DIMENSIONS)
                .context(format!(
                    "regex: {regex}",
                    regex = Self::RE_GET_INDEX_TARGET_DIMENSIONS
                ))?,

            db_driver,
            session_rx,
        })
    }

    async fn get_db_index(
        &self,
        metadata: IndexMetadata,
        node_state: mpsc::Sender<NodeState>,
        internals: mpsc::Sender<Internals>,
        cdc_error_notify: Arc<Notify>,
    ) -> GetDbIndexR {
        db_index::new(
            self.config_rx.clone(),
            self.db_driver.clone(),
            self.session_rx.clone(),
            metadata,
            node_state,
            internals,
            self.metrics.clone(),
            cdc_error_notify,
        )
        .await
    }

    async fn latest_schema_version(&self) -> LatestSchemaVersionR {
        let session = self
            .session_rx
            .borrow()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("No active session"))?;
        self.db_driver
            .execute_latest_schema_version(&session, &self.st_latest_schema_version)
            .await
    }

    async fn get_indexes(&self) -> GetIndexesR {
        let session = self
            .session_rx
            .borrow()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("No active session"))?;

        #[derive(Debug, derive_more::Display)]
        struct InvalidMetadata;

        let result = self
            .db_driver
            .execute_get_indexes(&session, &self.st_get_indexes)
            .await?
            .try_filter_map(
                |DbIndexInfo {
                     keyspace_name,
                     index_name,
                     table_name,
                     mut options,
                 }| {
                    let session = session.clone();
                    async move {
                        let cluster = self.db_driver.cluster(&session);
                        let Some(table) =
                            self.db_driver.table(&cluster, &keyspace_name, &table_name)
                        else {
                            return Err(anyhow!(
                                "table {keyspace_name}.{table_name} does not exist"
                            )
                            .context(InvalidMetadata));
                        };
                        let mut partition_key_count = 0;
                        let primary_key_columns = self
                            .db_driver
                            .partition_key(table)
                            .inspect(|_| {
                                partition_key_count += 1;
                            })
                            .chain(self.db_driver.clustering_key(table))
                            .collect_nonempty_arc()
                            .ok_or_else(|| {
                                anyhow!("table {table_name} has no primary key columns")
                                    .context(InvalidMetadata)
                            })?;
                        let Some(partition_key_count) = NonZeroUsize::new(partition_key_count)
                        else {
                            return Err(anyhow!("table {table_name} has no partition key columns")
                                .context(InvalidMetadata));
                        };
                        let is_alternator = keyspace_name.is_alternator();
                        let alternator_attribute_types = Arc::new(if is_alternator {
                            options
                                .remove("alternator_attribute_types")
                                .map(|v| parse_alternator_attribute_types(&v))
                                .unwrap_or_default()
                        } else {
                            BTreeMap::new()
                        });
                        Ok(options.remove("target").and_then(|target| {
                            let kind = db_index_kind_from_options(&mut options)?;
                            let unsupported = validate_primary_key_columns(&self.db_driver, table)
                                .err()
                                .map(|err| {
                                    warn!("Index {index_name} is unsupported: {err}");
                                    err.to_string()
                                });
                            from_target_option(&self.db_driver, table, target, kind, is_alternator)
                                .map(|(partitioning, target_column, filtering_columns)| {
                                    let index = DbCustomIndex {
                                        keyspace: keyspace_name,
                                        index: index_name.clone(),
                                        table: table_name,
                                        primary_key_columns,
                                        partition_key_count,
                                        target_columns: NonemptyArc::new([target_column])
                                            .expect("target column should be non-empty"),
                                        partitioning,
                                        filtering_columns,
                                        alternator_attribute_types,
                                        kind,
                                    };
                                    match unsupported {
                                        None => Either::Left(index),
                                        Some(reason) => {
                                            Either::Right(DbUnsupportedIndex { index, reason })
                                        }
                                    }
                                })
                                .inspect_err(|err| {
                                    warn!(
                                        "Skipping index {index_name} \
                                    due to invalid target option: {err}"
                                    );
                                })
                                .ok()
                        }))
                    }
                },
            )
            .try_collect::<Vec<_>>()
            .await
            .map(|indexes| indexes.into_iter().partition_map(identity));
        if let Err(err) = &result
            && err.is::<InvalidMetadata>()
        {
            // If we encountered invalid metadata, it's likely due to a concurrent schema change.
            // Refresh metadata and return an error to trigger a retry.
            self.db_driver.refresh_metadata(&session).await;
        }
        result
    }

    const RE_GET_INDEX_TARGET_DIMENSIONS: &str = r"^vector<float, (?<dimensions>\d+)>$";

    async fn get_index_target_dimensions(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
        target_column: ColumnName,
    ) -> GetIndexTargetDimensionsR {
        let session = self
            .session_rx
            .borrow()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("No active session"))?;

        if keyspace.is_alternator() {
            self.get_dimensions_from_index_options(&session, &keyspace, &table, &index)
                .await
        } else {
            self.get_dimensions_from_column_type(
                &session,
                &keyspace,
                &table,
                &index,
                &target_column,
            )
            .await
        }
    }

    /// Retrieves the vector dimensions for a CQL-native table by parsing the column type.
    async fn get_dimensions_from_column_type(
        &self,
        session: &T::Session,
        keyspace: &KeyspaceName,
        table: &TableName,
        index: &IndexName,
        target_column: &ColumnName,
    ) -> GetIndexTargetDimensionsR {
        let column_type = self
            .db_driver
            .execute_get_index_target_type(
                session,
                &self.st_get_index_target_type,
                keyspace,
                table,
                target_column,
            )
            .await?;

        // A missing row means the node that served the read has not applied the schema change yet.
        let Some(column_type) = column_type else {
            bail!(
                "no type of the column {target_column} for the table {keyspace}.{table} \
                of the index {index}"
            );
        };
        let dimensions = self
            .re_get_index_target_dimensions
            .captures(&column_type)
            .and_then(|captures| captures["dimensions"].parse::<usize>().ok())
            .and_then(|dimensions| {
                NonZeroUsize::new(dimensions).map(|dimensions| dimensions.into())
            });
        Ok(dimensions)
    }

    /// Retrieves the vector dimensions for an Alternator table from the index options.
    ///
    /// In Alternator, the schema has no native `VECTOR` type, so the dimension
    /// is stored in the index option `"dimensions"`.
    async fn get_dimensions_from_index_options(
        &self,
        session: &T::Session,
        keyspace: &KeyspaceName,
        table: &TableName,
        index: &IndexName,
    ) -> GetIndexTargetDimensionsR {
        let index_options = self
            .db_driver
            .execute_get_index_options(session, &self.st_get_index_options, keyspace, table, index)
            .await?;

        let Some(mut index_options) = index_options else {
            bail!("no options for the index {index}");
        };
        let dimensions = index_options
            .remove("dimensions")
            .and_then(|s| s.parse::<usize>().ok())
            .and_then(|dimensions| {
                NonZeroUsize::new(dimensions).map(|dimensions| dimensions.into())
            });
        Ok(dimensions)
    }

    async fn get_index_version(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetIndexVersionR {
        let session = self
            .session_rx
            .borrow()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("No active session"))?;
        let options = self
            .db_driver
            .execute_get_index_options(
                &session,
                &self.st_get_index_options,
                &keyspace,
                &table,
                &index,
            )
            .await?;
        Ok(options.map(|mut options| {
            IndexVersion(
                options
                    .remove("index_version")
                    .and_then(|s| s.parse::<Uuid>().ok())
                    .unwrap_or_default(),
            )
        }))
    }

    async fn get_index_options(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> anyhow::Result<Option<BTreeMap<String, String>>> {
        let session = self
            .session_rx
            .borrow()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("No active session"))?;
        self.db_driver
            .execute_get_index_options(
                &session,
                &self.st_get_index_options,
                &keyspace,
                &table,
                &index,
            )
            .await
    }

    async fn get_vs_index_params(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetVsIndexParamsR {
        let options = self.get_index_options(keyspace, table, index).await?;
        Ok(options.map(|options| {
            let connectivity: Connectivity =
                parse_index_option(&options, "maximum_node_connections");
            let expansion_add: ExpansionAdd =
                parse_index_option(&options, "construction_beam_width");
            let expansion_search: ExpansionSearch =
                parse_index_option(&options, "search_beam_width");
            let space_type: SpaceType = parse_index_option(&options, "similarity_function");
            let quantization: Quantization = parse_index_option(&options, "quantization");
            (
                connectivity,
                expansion_add,
                expansion_search,
                space_type,
                quantization,
            )
        }))
    }

    async fn get_fts_index_params(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetFtsIndexParamsR {
        let options = self.get_index_options(keyspace, table, index).await?;
        Ok(options.map(|options| {
            let analyzer: Analyzer = parse_index_option(&options, "analyzer");
            let positions: Positions = parse_index_option(&options, "positions");
            IndexOptionsFts {
                analyzer,
                positions,
            }
        }))
    }

    async fn get_pattern_index_params(
        &self,
        keyspace: KeyspaceName,
        table: TableName,
        index: IndexName,
    ) -> GetPatternIndexParamsR {
        let options = self.get_index_options(keyspace, table, index).await?;
        Ok(options.map(|options| {
            let case_sensitive: CaseSensitive = parse_index_option(&options, "case_sensitive");
            IndexOptionsPattern { case_sensitive }
        }))
    }

    async fn is_valid_index(&self, metadata: IndexMetadata) -> IsValidIndexR {
        let Some(session) = self.session_rx.borrow().clone() else {
            debug!("is_valid_index: no active session for {}", metadata.key());
            return false;
        };

        let cluster = self.db_driver.cluster(&session);

        // check a keyspace
        if !self
            .db_driver
            .is_keyspace(&cluster, &metadata.keyspace_name)
        {
            debug!(
                "is_valid_index: no keyspace in a cluster state for {}",
                metadata.key()
            );
            // missing the keyspace in the cluster_state, metadata should be refreshed
            self.db_driver.refresh_metadata(&session).await;
            return false;
        };

        // check a table
        if !self
            .db_driver
            .is_table(&cluster, &metadata.keyspace_name, &metadata.table_name)
        {
            debug!("is_valid_index: no table for {}", metadata.key());
            // missing the table in the cluster_state, metadata should be refreshed
            self.db_driver.refresh_metadata(&session).await;
            return false;
        }

        // check a cdc log table
        if !self
            .db_driver
            .is_cdc(&cluster, &metadata.keyspace_name, &metadata.table_name)
        {
            debug!("is_valid_index: no cdc log for {}", metadata.key());
            // missing the cdc log in the cluster_state, metadata should be refreshed
            self.db_driver.refresh_metadata(&session).await;
            return false;
        }

        true
    }

    async fn is_valid_schema(&self, schema_version: Uuid) -> IsValidSchemaR {
        let Some(session) = self.session_rx.borrow().clone() else {
            debug!("is_valid_schema: no active session");
            return false;
        };
        let Ok(Some(agreed_version)) = self.db_driver.check_schema_agreement(&session).await else {
            debug!("is_valid_schema: schema not agreed");
            return false;
        };
        agreed_version == schema_version
    }
}

#[derive(Debug, serde::Deserialize)]
struct TargetOption {
    #[serde(rename = "tc")]
    target_column: String,
    #[serde(rename = "pk", default)]
    partition_key_columns: Vec<String>,
    #[serde(rename = "fc", default)]
    filter_columns: Vec<String>,
}

#[derive(Debug, serde::Deserialize)]
struct LegacyTargetOption {
    pk: Vec<String>,
    ck: Vec<String>,
}

fn parse_target_option<T: DbDriver>(
    db_driver: &T,
    table: &T::Table,
    value: &str,
) -> anyhow::Result<Option<TargetOption>> {
    if let Ok(target) = serde_json::from_str::<TargetOption>(value) {
        return Ok(Some(target));
    }
    if let Ok(legacy) = serde_json::from_str::<LegacyTargetOption>(value) {
        return Ok(Some(convert_legacy_target_option(
            db_driver, table, legacy,
        )?));
    };
    Ok(None)
}

/// Parses an Alternator index's "alternator_attribute_types" option: a JSON
/// map from attribute name to declared DynamoDB type ("S"/"N"/"B"). While
/// in Alternator in general attributes do not have a declared type, those
/// used in SearchSchema (i.e. filtering and hash columns) do have a declared
/// type, and Alternator stores it here, in alternator_attribute_types.
fn parse_alternator_attribute_types(value: &str) -> BTreeMap<ColumnName, NativeType> {
    serde_json::from_str::<BTreeMap<String, String>>(value)
        .unwrap_or_else(|err| {
            warn!(
                "unsupported value '{value}' of the index option 'alternator_attribute_types': {err}, \
                using the default"
            );
            BTreeMap::new()
        })
        .into_iter()
        .filter_map(|(name, dynamodb_type)| {
            let native_type = match dynamodb_type.as_str() {
                "S" => NativeType::Text,
                "N" => NativeType::Decimal,
                "B" => NativeType::Blob,
                _ => {
                    warn!(
                        "unsupported declared type '{dynamodb_type}' for attribute '{name}' \
                        in the index option 'alternator_attribute_types', ignoring"
                    );
                    return None;
                }
            };
            Some((ColumnName::from(name), native_type))
        })
        .collect()
}

fn convert_legacy_target_option<T: DbDriver>(
    db_driver: &T,
    table: &T::Table,
    mut target_option: LegacyTargetOption,
) -> anyhow::Result<TargetOption> {
    let is_local = target_option.pk.iter().all(|pk_col| {
        db_driver
            .partition_key(table)
            .any(|col| col.as_ref() == pk_col)
    });

    if is_local {
        let Some(target_column) = target_option.ck.first().cloned() else {
            bail!("invalid target option: ck is empty for local index");
        };
        let filter_columns = target_option.ck.split_off(1);
        return Ok(TargetOption {
            target_column,
            partition_key_columns: target_option.pk,
            filter_columns,
        });
    }

    if target_option.pk.len() != 1 {
        bail!("invalid target option: pk should contains only vector column for a global index");
    }
    let target_column = target_option.pk.remove(0);
    Ok(TargetOption {
        target_column,
        partition_key_columns: vec![],
        filter_columns: target_option.ck,
    })
}

fn db_index_kind_from_options(options: &mut BTreeMap<String, String>) -> Option<DbIndexKind> {
    match options.remove("class_name").as_deref() {
        Some("vector_index") | None => Some(DbIndexKind::VectorSearch),
        Some("fulltext_index") => Some(DbIndexKind::FullTextSearch),
        Some("pattern_index") => Some(DbIndexKind::Pattern),
        Some(unknown) => {
            debug!("unrecognized index class_name: {unknown:?}, skipping index");
            None
        }
    }
}

fn from_target_option<T: DbDriver>(
    db_driver: &T,
    table: &T::Table,
    value: String,
    kind: DbIndexKind,
    is_alternator: bool,
) -> anyhow::Result<(DbIndexPartitioning, ColumnName, Arc<[ColumnName]>)> {
    let Some(target) = parse_target_option(db_driver, table, &value)? else {
        // Global index with a single target column
        return Ok((DbIndexPartitioning::Global, value.into(), Arc::new([])));
    };

    // Alternator's tc/pk columns may not be real columns in the table.
    if !is_alternator {
        validate_target_column(db_driver, table, &target.target_column, kind)?;
    }

    let partitioning = if target.partition_key_columns.is_empty() {
        DbIndexPartitioning::Global
    } else {
        if !is_alternator
            && let Some(invalid) = target
                .partition_key_columns
                .iter()
                .find(|pk_col| db_driver.column(table, &(*pk_col).into()).is_none())
        {
            bail!("invalid target option: pk column {invalid} is not in the table's columns");
        }
        DbIndexPartitioning::Local(
            target
                .partition_key_columns
                .into_iter()
                .map(ColumnName::from)
                .collect_nonempty_arc()
                .ok_or_else(|| {
                    anyhow!("invalid target option: failed to parse partition key columns")
                })?,
        )
    };

    Ok((
        partitioning,
        target.target_column.into(),
        target
            .filter_columns
            .into_iter()
            .map(ColumnName::from)
            .collect(),
    ))
}

fn validate_target_column<T: DbDriver>(
    db_driver: &T,
    table: &T::Table,
    target_name: &str,
    kind: DbIndexKind,
) -> anyhow::Result<()> {
    let column = db_driver
        .column(table, &target_name.into())
        .ok_or_else(|| {
            anyhow!("invalid target option: column {target_name} does not exist in a table")
        })?;
    validate_column_type_for_kind(target_name, &column.typ, kind)
}

fn validate_primary_key_columns<T: DbDriver>(
    db_driver: &T,
    table: &T::Table,
) -> Result<(), UnsupportedPrimaryKeyType> {
    for name in db_driver
        .partition_key(table)
        .chain(db_driver.clustering_key(table))
    {
        let column = db_driver
            .column(table, &name)
            .expect("primary key column should be in the table columns");
        if !cql_types::is_supported(&column.typ) {
            return Err(UnsupportedPrimaryKeyType {
                column: name,
                typ: column.typ.to_string(),
            });
        }
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error(
    "unsupported primary key column type: column {column} has type {typ}, \
    which cannot be represented in an index primary key"
)]
struct UnsupportedPrimaryKeyType {
    column: ColumnName,
    typ: String,
}

fn validate_column_type_for_kind(
    target_name: &str,
    column_type: &ColumnType,
    kind: DbIndexKind,
) -> anyhow::Result<()> {
    match kind {
        DbIndexKind::VectorSearch => {
            if !matches!(column_type, ColumnType::Vector { .. }) {
                bail!(
                    "invalid target option: column {target_name} is not a vector column in a table"
                );
            }
        }
        DbIndexKind::FullTextSearch | DbIndexKind::Pattern => {
            if !matches!(
                column_type,
                ColumnType::Native(NativeType::Text) | ColumnType::Native(NativeType::Ascii)
            ) {
                bail!(
                    "invalid target option: column {target_name} is not a text column in a table"
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use mockall::automock;
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use tracing::debug;

    #[automock]
    pub(crate) trait SimDb {
        fn get_db_index(
            &self,
            metadata: IndexMetadata,
            tx: oneshot::Sender<GetDbIndexR>,
        ) -> impl Future<Output = ()> + Send + 'static;

        fn latest_schema_version(
            &self,
            tx: oneshot::Sender<LatestSchemaVersionR>,
        ) -> impl Future<Output = ()> + Send + 'static;

        fn get_indexes(
            &self,
            tx: oneshot::Sender<GetIndexesR>,
        ) -> impl Future<Output = ()> + Send + 'static;

        fn get_index_version(
            &self,
            keyspace: KeyspaceName,
            table: TableName,
            index: IndexName,
            tx: oneshot::Sender<GetIndexVersionR>,
        ) -> impl Future<Output = ()> + Send + 'static;

        fn get_index_target_dimensions(
            &self,
            keyspace: KeyspaceName,
            table: TableName,
            target_column: ColumnName,
            index: IndexName,
            tx: oneshot::Sender<GetIndexTargetDimensionsR>,
        ) -> impl Future<Output = ()> + Send + 'static;

        fn get_vs_index_params(
            &self,
            keyspace: KeyspaceName,
            table: TableName,
            index: IndexName,
            tx: oneshot::Sender<GetVsIndexParamsR>,
        ) -> impl Future<Output = ()> + Send + 'static;

        fn get_fts_index_params(
            &self,
            keyspace: KeyspaceName,
            table: TableName,
            index: IndexName,
            tx: oneshot::Sender<GetFtsIndexParamsR>,
        ) -> impl Future<Output = ()> + Send + 'static;

        fn get_pattern_index_params(
            &self,
            keyspace: KeyspaceName,
            table: TableName,
            index: IndexName,
            tx: oneshot::Sender<GetPatternIndexParamsR>,
        ) -> impl Future<Output = ()> + Send + 'static;

        fn is_valid_index(
            &self,
            metadata: IndexMetadata,
            tx: oneshot::Sender<IsValidIndexR>,
        ) -> impl Future<Output = ()> + Send + 'static;

        fn is_valid_schema(
            &self,
            schema_version: Uuid,
            tx: oneshot::Sender<IsValidSchemaR>,
        ) -> impl Future<Output = ()> + Send + 'static;
    }

    pub(crate) fn new(sim: impl SimDb + Send + 'static) -> mpsc::Sender<Db> {
        with_size(10, sim)
    }

    pub(crate) fn with_size(size: usize, sim: impl SimDb + Send + 'static) -> mpsc::Sender<Db> {
        let (tx, mut rx) = mpsc::channel(size);

        tokio::spawn(
            async move {
                debug!("starting");

                while let Some(msg) = rx.recv().await {
                    match msg {
                        Db::GetDbIndex { metadata, tx } => sim.get_db_index(metadata, tx).await,

                        Db::LatestSchemaVersion { tx } => sim.latest_schema_version(tx).await,

                        Db::GetIndexes { tx } => sim.get_indexes(tx).await,

                        Db::GetIndexVersion {
                            keyspace,
                            table,
                            index,
                            tx,
                        } => sim.get_index_version(keyspace, table, index, tx).await,

                        Db::GetIndexTargetDimensions {
                            keyspace,
                            table,
                            target_column,
                            index,
                            tx,
                        } => {
                            sim.get_index_target_dimensions(
                                keyspace,
                                table,
                                target_column,
                                index,
                                tx,
                            )
                            .await
                        }

                        Db::GetVsIndexParams {
                            keyspace,
                            table,
                            index,
                            tx,
                        } => sim.get_vs_index_params(keyspace, table, index, tx).await,

                        Db::GetFtsIndexParams {
                            keyspace,
                            table,
                            index,
                            tx,
                        } => sim.get_fts_index_params(keyspace, table, index, tx).await,

                        Db::GetPatternIndexParams {
                            keyspace,
                            table,
                            index,
                            tx,
                        } => {
                            sim.get_pattern_index_params(keyspace, table, index, tx)
                                .await
                        }

                        Db::IsValidIndex { metadata, tx } => sim.is_valid_index(metadata, tx).await,

                        Db::IsValidSchema { schema_version, tx } => {
                            sim.is_valid_schema(schema_version, tx).await
                        }
                    }
                }

                debug!("finished");
            }
            .instrument(error_span!("engine-test")),
        );

        tx
    }

    #[test]
    fn index_option_is_parsed_when_supported() {
        let options = BTreeMap::from([("maximum_node_connections".to_string(), "48".to_string())]);

        assert_eq!(
            parse_index_option::<Connectivity>(&options, "maximum_node_connections"),
            Connectivity::from(48)
        );
    }

    #[test]
    fn index_option_falls_back_to_default_when_unsupported() {
        let options = BTreeMap::from([("search_beam_width".to_string(), "many".to_string())]);

        assert_eq!(
            parse_index_option::<ExpansionSearch>(&options, "search_beam_width"),
            ExpansionSearch::default()
        );
    }

    #[test]
    fn index_option_falls_back_to_default_when_missing() {
        assert_eq!(
            parse_index_option::<Connectivity>(&BTreeMap::new(), "maximum_node_connections"),
            Connectivity::default()
        );
    }

    #[test]
    fn reconnects_when_cql_translation_map_changes() {
        let from = SocketAddr::from(([127, 0, 0, 1], 9042));
        let old_to = SocketAddr::from(([127, 0, 0, 1], 9142));
        let new_to = SocketAddr::from(([127, 0, 0, 1], 9242));

        let old_config = Config {
            cql_uri_translation_map: Some(HashMap::from([(from, old_to)])),
            ..Config::default()
        };
        let new_config = Config {
            cql_uri_translation_map: Some(HashMap::from([(from, new_to)])),
            ..Config::default()
        };

        assert_eq!(
            reconnect_reasons(&old_config, &new_config),
            vec!["CQL URI translation map"]
        );
    }

    #[test]
    fn reconnects_when_cql_preferred_datacenter_changes() {
        let old_config = Config {
            cql_preferred_datacenter: Some("dc1".to_string()),
            ..Config::default()
        };
        let new_config = Config {
            cql_preferred_datacenter: Some("dc2".to_string()),
            ..Config::default()
        };

        assert_eq!(
            reconnect_reasons(&old_config, &new_config),
            vec!["CQL preferred datacenter"]
        );
    }

    #[test]
    fn reconnects_when_cql_preferred_datacenter_cleared() {
        let old_config = Config {
            cql_preferred_datacenter: Some("dc1".to_string()),
            ..Config::default()
        };
        let new_config = Config::default();

        assert_eq!(
            reconnect_reasons(&old_config, &new_config),
            vec!["CQL preferred datacenter"]
        );
    }

    #[test]
    fn reconnects_when_cql_preferred_rack_changes() {
        let old_config = Config {
            cql_preferred_datacenter: Some("dc1".to_string()),
            cql_preferred_rack: Some("rack1".to_string()),
            ..Config::default()
        };
        let new_config = Config {
            cql_preferred_datacenter: Some("dc1".to_string()),
            cql_preferred_rack: Some("rack2".to_string()),
            ..Config::default()
        };

        assert_eq!(
            reconnect_reasons(&old_config, &new_config),
            vec!["CQL preferred rack"]
        );
    }

    #[test]
    fn reconnects_when_cql_preferred_rack_cleared() {
        let old_config = Config {
            cql_preferred_datacenter: Some("dc1".to_string()),
            cql_preferred_rack: Some("rack1".to_string()),
            ..Config::default()
        };
        let new_config = Config {
            cql_preferred_datacenter: Some("dc1".to_string()),
            ..Config::default()
        };

        assert_eq!(
            reconnect_reasons(&old_config, &new_config),
            vec!["CQL preferred rack"]
        );
    }

    #[test]
    fn reconnects_when_password_changes() {
        let config = |password: &str| Config {
            credentials: Some(crate::Credentials {
                username: Some("vector_store".to_string()),
                password: Some(secrecy::SecretString::new(password.into())),
                certificate_path: None,
            }),
            ..Config::default()
        };

        assert_eq!(
            reconnect_reasons(&config("old_pass"), &config("new_pass")),
            vec!["ScyllaDB credentials"]
        );
        assert!(reconnect_reasons(&config("old_pass"), &config("old_pass")).is_empty());
    }

    #[test]
    fn cql_user_masks_the_username_and_omits_the_password() {
        let credentials = Credentials {
            username: Some("vector_store".to_string()),
            password: Some(secrecy::SecretString::new("s3ntinel-pa55word".into())),
            certificate_path: None,
        };

        let description = CqlUser(Some(&credentials)).to_string();

        assert_eq!(description, "configured username \"ve**********\"");
    }

    #[test]
    fn cql_user_without_a_username() {
        let certificate_only = Credentials {
            username: None,
            password: None,
            certificate_path: Some("/path/to/cert.pem".into()),
        };

        assert_eq!(CqlUser(None).to_string(), "no username configured");
        assert_eq!(
            CqlUser(Some(&certificate_only)).to_string(),
            "no username configured"
        );
    }

    #[test]
    fn cql_user_masks_the_username_in_an_error() {
        let credentials = Credentials {
            username: Some("admin".to_string()),
            password: None,
            certificate_path: None,
        };
        let error =
            anyhow!("Authentication error, Error message: admin is not permitted to log in");

        assert_eq!(
            CqlUser(Some(&credentials)).describe_error(&error),
            "Authentication error, Error message: ad*** is not permitted to log in"
        );
        assert_eq!(
            CqlUser(None).describe_error(&error),
            "Authentication error, Error message: admin is not permitted to log in"
        );
    }

    #[derive(Debug, thiserror::Error)]
    #[error("bad credentials")]
    struct ServerError;

    /// Repeats the text of its cause in its own, the way the ScyllaDB driver's errors do.
    #[derive(Debug, thiserror::Error)]
    #[error("the connection pool is broken: {0}")]
    struct DriverError(#[source] ServerError);

    #[test]
    fn error_chain_prints_a_cause_once_when_the_error_repeats_it() {
        let error = anyhow::Error::from(DriverError(ServerError));

        assert_eq!(
            format!("{error:#}"),
            "the connection pool is broken: bad credentials: bad credentials"
        );
        assert_eq!(
            error_chain(&error),
            "the connection pool is broken: bad credentials"
        );
    }

    #[test]
    fn error_chain_keeps_a_cause_that_the_error_does_not_repeat() {
        let error = anyhow::Error::from(DriverError(ServerError))
            .context("Failed to read certificate file");

        assert_eq!(
            error_chain(&error),
            "Failed to read certificate file: the connection pool is broken: bad credentials"
        );
    }

    #[test]
    fn db_index_kind_from_options_vector() {
        let mut options = BTreeMap::from([("class_name".to_string(), "vector_index".to_string())]);
        assert_eq!(
            db_index_kind_from_options(&mut options),
            Some(DbIndexKind::VectorSearch)
        );
        assert!(!options.contains_key("class_name"));
    }

    #[test]
    fn db_index_kind_from_options_fts() {
        let mut options =
            BTreeMap::from([("class_name".to_string(), "fulltext_index".to_string())]);
        assert_eq!(
            db_index_kind_from_options(&mut options),
            Some(DbIndexKind::FullTextSearch)
        );
        assert!(!options.contains_key("class_name"));
    }

    #[test]
    fn db_index_kind_from_options_pattern() {
        let mut options = BTreeMap::from([("class_name".to_string(), "pattern_index".to_string())]);
        assert_eq!(
            db_index_kind_from_options(&mut options),
            Some(DbIndexKind::Pattern)
        );
        assert!(!options.contains_key("class_name"));
    }

    #[test]
    fn db_index_kind_from_options_absent() {
        let mut options = BTreeMap::new();
        assert_eq!(
            db_index_kind_from_options(&mut options),
            Some(DbIndexKind::VectorSearch)
        );
    }

    #[test]
    fn db_index_kind_from_options_unknown_returns_none() {
        let mut options = BTreeMap::from([("class_name".to_string(), "unknown_kind".to_string())]);
        assert_eq!(db_index_kind_from_options(&mut options), None);
    }

    #[test]
    fn parse_alternator_attribute_types_valid() {
        let types =
            parse_alternator_attribute_types(r#"{"color": "S", "price": "N", "thumbnail": "B"}"#);
        assert_eq!(
            types,
            BTreeMap::from([
                (ColumnName::from("color"), NativeType::Text),
                (ColumnName::from("price"), NativeType::Decimal),
                (ColumnName::from("thumbnail"), NativeType::Blob),
            ])
        );
    }

    #[test]
    fn parse_alternator_attribute_types_empty_object() {
        assert!(parse_alternator_attribute_types("{}").is_empty());
    }

    #[test]
    fn parse_alternator_attribute_types_malformed_json_defaults_to_empty() {
        assert!(parse_alternator_attribute_types("not json").is_empty());
        assert!(parse_alternator_attribute_types(r#"{"color": 5}"#).is_empty());
    }

    #[test]
    fn parse_alternator_attribute_types_unrecognized_type_is_omitted() {
        // "BOOL" isn't one of the DynamoDB types we synthesize a NativeType
        // for - the column is omitted rather than kept with a placeholder,
        // so it's indistinguishable from a column with no declared type.
        let types = parse_alternator_attribute_types(r#"{"flag": "BOOL", "color": "S"}"#);
        assert_eq!(
            types,
            BTreeMap::from([(ColumnName::from("color"), NativeType::Text)])
        );
    }

    #[test]
    fn validate_vector_search_accepts_vector_column() {
        let col_type = ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Float)),
            dimensions: 128,
        };
        assert!(validate_column_type_for_kind("emb", &col_type, DbIndexKind::VectorSearch).is_ok());
    }

    #[test]
    fn validate_vector_search_rejects_non_vector_column() {
        let col_type = ColumnType::Native(NativeType::Text);
        let result = validate_column_type_for_kind("col", &col_type, DbIndexKind::VectorSearch);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("not a vector column")
        );
    }

    #[test]
    fn validate_fts_accepts_text_column() {
        let col_type = ColumnType::Native(NativeType::Text);
        assert!(
            validate_column_type_for_kind("doc", &col_type, DbIndexKind::FullTextSearch).is_ok()
        );
    }

    #[test]
    fn validate_fts_accepts_ascii_column() {
        let col_type = ColumnType::Native(NativeType::Ascii);
        assert!(
            validate_column_type_for_kind("doc", &col_type, DbIndexKind::FullTextSearch).is_ok()
        );
    }

    #[test]
    fn validate_fts_rejects_non_text_column() {
        let col_type = ColumnType::Native(NativeType::Int);
        let result = validate_column_type_for_kind("col", &col_type, DbIndexKind::FullTextSearch);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("not a text column")
        );
    }

    #[test]
    fn validate_fts_rejects_vector_column() {
        let col_type = ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Float)),
            dimensions: 3,
        };
        let result = validate_column_type_for_kind("col", &col_type, DbIndexKind::FullTextSearch);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("not a text column")
        );
    }

    #[test]
    fn validate_pattern_accepts_text_column() {
        let col_type = ColumnType::Native(NativeType::Text);
        assert!(validate_column_type_for_kind("doc", &col_type, DbIndexKind::Pattern).is_ok());
    }

    #[test]
    fn validate_pattern_accepts_ascii_column() {
        let col_type = ColumnType::Native(NativeType::Ascii);
        assert!(validate_column_type_for_kind("doc", &col_type, DbIndexKind::Pattern).is_ok());
    }

    #[test]
    fn validate_pattern_rejects_non_text_column() {
        let col_type = ColumnType::Native(NativeType::Int);
        let result = validate_column_type_for_kind("col", &col_type, DbIndexKind::Pattern);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("not a text column")
        );
    }

    #[test]
    fn validate_pattern_rejects_vector_column() {
        let col_type = ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Float)),
            dimensions: 3,
        };
        let result = validate_column_type_for_kind("col", &col_type, DbIndexKind::Pattern);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("not a text column")
        );
    }
}
