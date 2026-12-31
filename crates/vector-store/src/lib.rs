/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

mod alternator;
mod async_in_progress;
mod config_manager;
mod cql_types;
mod db;
mod db_cdc;
mod db_driver;
mod db_index;
mod db_value;
mod distance;
mod engine;
mod file_monitor;
mod fts_index;
mod highlight_body;
mod httproutes;
mod httpserver;
mod index_key;
mod indexes;
mod info;
mod internals;
mod invariant_key;
mod memory;
mod metrics;
mod monitor_indexes;
mod monitor_items;
mod node_state;
mod nonempty;
mod partition_key;
mod pattern_index;
mod perf;
mod primary_key;
mod similarity;
mod table;
mod tantivy;
mod timestamp;
pub mod tls;
mod tracing_output;
mod vector;
mod vs_index;
mod worker;

use crate::async_in_progress::AsyncInProgress;
pub use crate::config_manager::ConfigManager;
pub use crate::config_manager::ConfigReceivers;
pub use crate::config_manager::HttpServerConfig;
pub use crate::config_manager::load_config;
pub use crate::db_driver::CdcLogReaderConfig;
pub use crate::db_driver::DbColumn;
pub use crate::db_driver::DbDriver;
pub use crate::db_driver::DbIndexInfo;
pub use crate::db_value::DbRow;
pub use crate::db_value::DbValue;
pub use crate::distance::Distance;
pub use crate::httpserver::HttpServer;
pub use crate::httpserver::HttpServerExt;
pub use crate::index_key::IndexKey;
use crate::indexes::Indexes;
pub use crate::info::Info;
use crate::metrics::Metrics;
pub use crate::nonempty::NonemptyArc;
use crate::nonempty::NonemptyBox;
pub use crate::nonempty::NonemptyIteratorExt;
pub use crate::partition_key::PartitionKey;
pub use crate::primary_key::PrimaryKey;
pub use crate::similarity::SimilarityScore;
pub use crate::table::PartitionId;
pub use crate::table::PrimaryId;
use crate::timestamp::Timestamp;
use crate::timestamp::Timestamped;
pub use crate::tracing_output::TracingOutput;
pub use crate::tracing_output::stdout_is_journal;
pub use crate::tracing_output::stdout_is_terminal;
pub use crate::tracing_output::tracing_layer;
pub use crate::vector::Vector;
use crate::vs_index::VsIndexFactory;
use scylla::cluster::metadata::ColumnType;
use scylla::cluster::metadata::NativeType;
use scylla::serialize::SerializationError;
use scylla::serialize::value::SerializeValue;
use scylla::serialize::writers::CellWriter;
use scylla::serialize::writers::WrittenCellProof;
use scylla::value::CqlValue;
use scylla_cdc::CqlIdentifier;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt::Display;
use std::hash::Hash;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::RwLock;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::signal;
use tokio::sync::mpsc::Sender;
use utoipa::openapi::OpenApi;
use uuid::Uuid;

/// A CQL string literal that is always properly single-quoted when formatted
/// for use in CQL statements.
///
/// The inner value stores the already-quoted form of the string.
/// The [`Display`](std::fmt::Display) implementation outputs it in single quotes
/// with embedded single-quote characters escaped by doubling them
/// (`'` -> `''`), following the CQL grammar for string constants.
pub(crate) struct CqlLiteral {
    quoted: String,
}

impl CqlLiteral {
    /// Creates a new `CqlLiteral`, preserving the value exactly as given.
    ///
    /// The value will be single-quoted when formatted, with any embedded
    /// single quotes escaped by doubling.
    pub(crate) fn new(value: impl AsRef<str>) -> Self {
        let quoted = format!("'{}'", value.as_ref().replace('\'', "''"));
        Self { quoted }
    }
}

impl std::fmt::Display for CqlLiteral {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.quoted)
    }
}

pub(crate) struct KeyspaceIdentifier {
    cql_identifier: CqlIdentifier,
    is_alternator: bool,
}

impl<T: AsRef<str>> From<T> for KeyspaceIdentifier {
    fn from(value: T) -> Self {
        let value = value.as_ref();
        Self {
            cql_identifier: CqlIdentifier::new(value),
            is_alternator: value.starts_with("alternator_"),
        }
    }
}

impl KeyspaceIdentifier {
    pub(crate) fn is_alternator(&self) -> bool {
        self.is_alternator
    }
}

impl std::fmt::Display for KeyspaceIdentifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.cql_identifier.fmt(f)
    }
}

pub(crate) struct TableIdentifier {
    cql_identifier: CqlIdentifier,
}

impl<T: AsRef<str>> From<T> for TableIdentifier {
    fn from(value: T) -> Self {
        Self {
            cql_identifier: CqlIdentifier::new(value.as_ref()),
        }
    }
}

impl std::fmt::Display for TableIdentifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.cql_identifier.fmt(f)
    }
}

/// Which data provider a DiskANN index is built on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DiskannBackendKind {
    #[default]
    Inmem,
    Scylla,
}

impl FromStr for DiskannBackendKind {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "inmem" => Ok(Self::Inmem),
            "scylla" => Ok(Self::Scylla),
            _ => Err(anyhow::anyhow!("Unknown DiskANN backend: {s}")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct DiskannAlpha(f32);

impl DiskannAlpha {
    pub fn new(value: f32) -> Result<Self, String> {
        if !value.is_finite() {
            Err(format!("DiskannAlpha must be finite, got {value}"))
        } else if value <= 0.0 {
            Err(format!("DiskannAlpha must be > 0, got {value}"))
        } else {
            Ok(Self(value))
        }
    }

    pub fn get(self) -> f32 {
        self.0
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub vector_store_addr: std::net::SocketAddr,
    pub scylladb_uri: String,
    pub threads: Option<usize>,
    pub memory_limit: Option<u64>,
    pub memory_usage_check_interval: Option<Duration>,
    pub opensearch_addr: Option<String>,
    pub credentials: Option<Credentials>,
    pub usearch_simulator: Option<Vec<Duration>>,
    pub modify_admission: ModifyAdmission,
    pub diskann_alpha: Option<DiskannAlpha>,
    pub diskann_max_points: Option<NonZeroUsize>,
    pub diskann_backend: Option<DiskannBackendKind>,
    pub fts_max_query_length: Option<NonZeroUsize>,
    pub alter_index_simulator: bool,
    pub cql_connection_timeout: Option<Duration>,
    pub cql_keepalive_interval: Option<Duration>,
    pub cql_keepalive_timeout: Option<Duration>,
    pub cql_tcp_keepalive_interval: Option<Duration>,
    pub cql_uri_translation_map: Option<HashMap<SocketAddr, SocketAddr>>,
    pub cql_preferred_datacenter: Option<String>,
    pub cql_preferred_rack: Option<String>,
    pub cdc_safety_interval: Option<Duration>,
    pub cdc_sleep_interval: Option<Duration>,
    pub cdc_fine_safety_interval: Option<Duration>,
    pub cdc_fine_sleep_interval: Option<Duration>,
    pub monitor_indexes_interval: Option<Duration>,
    pub engine_status_update_interval: Option<Duration>,
    pub disable_colors: bool,
    pub tls_cert_path: Option<std::path::PathBuf>,
    pub tls_key_path: Option<std::path::PathBuf>,
    pub mtls_addr: SocketAddr,
    pub mtls_ca_cert_path: Option<std::path::PathBuf>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            vector_store_addr: "127.0.0.1:6080".parse().unwrap(),
            scylladb_uri: "127.0.0.1:9042".to_string(),
            threads: None,
            memory_limit: None,
            memory_usage_check_interval: None,
            opensearch_addr: None,
            credentials: None,
            usearch_simulator: None,
            modify_admission: ModifyAdmission::default(),
            diskann_alpha: None,
            diskann_max_points: None,
            diskann_backend: None,
            fts_max_query_length: None,
            alter_index_simulator: false,
            disable_colors: false,
            tls_cert_path: None,
            tls_key_path: None,
            mtls_addr: "127.0.0.1:6081".parse().unwrap(),
            mtls_ca_cert_path: None,
            cql_connection_timeout: None,
            cql_keepalive_interval: None,
            cql_keepalive_timeout: None,
            cql_tcp_keepalive_interval: None,
            cql_uri_translation_map: None,
            cql_preferred_datacenter: None,
            cql_preferred_rack: None,
            cdc_safety_interval: None,
            cdc_sleep_interval: None,
            cdc_fine_safety_interval: None,
            cdc_fine_sleep_interval: None,
            monitor_indexes_interval: None,
            engine_status_update_interval: None,
        }
    }
}

/// How a usearch index admits modifications while searches wait (the DiskANN and OpenSearch
/// indexes do not use it yet).
///
/// Searches go first: the index takes a modification only when no search is queued. Under a busy
/// search load that happens about a hundred times a second whatever the machine, so with one
/// modification per such gap ingest falls to ~70-120 rows/s (VECTOR-951). A batch lets more through
/// each time: after a modification, up to `batch_size` more queued ones follow, until the queue runs
/// empty. The write stream refills the queue as the batch drains it, so under a sustained stream a
/// batch takes all `batch_size`: a large value lets writes hold searches off for that long.
///
/// The default batch is the modification queue's depth (3 per worker) and `max_wait` is
/// `DEFAULT_MODIFY_MAX_WAIT`: on 10M and 100M indexes this kept up with a write stream at 20-25% of
/// the ingest capacity for 14-25% of the search throughput and ~20 ms more p99 under a saturating
/// search. `batch_size` 0 takes one modification per gap and a zero `max_wait` turns it off, which
/// favours searches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModifyAdmission {
    /// Queued modifications taken after the first one before searches again; `None`: the
    /// modification queue's depth.
    pub batch_size: Option<usize>,
    /// Once no modification was taken for this long, one (and its batch) goes ahead of queued
    /// searches; `None`: never.
    pub max_wait: Option<Duration>,
}

pub const DEFAULT_MODIFY_MAX_WAIT: Duration = Duration::from_millis(100);

impl Default for ModifyAdmission {
    fn default() -> Self {
        Self {
            batch_size: None,
            max_wait: Some(DEFAULT_MODIFY_MAX_WAIT),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Credentials {
    pub username: Option<String>,
    pub password: Option<secrecy::SecretString>,
    pub certificate_path: Option<std::path::PathBuf>,
}

#[derive(
    Clone,
    Debug,
    Eq,
    Hash,
    PartialEq,
    derive_more::AsRef,
    derive_more::Display,
    derive_more::From,
    derive_more::Into,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// A keyspace name in a db.
pub struct KeyspaceName(String);

impl KeyspaceName {
    /// Returns true if this keyspace is backed by Alternator (DynamoDB-compatible API).
    /// Alternator keyspaces are prefixed with `alternator_`.
    fn is_alternator(&self) -> bool {
        self.0.starts_with("alternator_")
    }
}

impl SerializeValue for KeyspaceName {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> Result<WrittenCellProof<'b>, SerializationError> {
        <String as SerializeValue>::serialize(&self.0, typ, writer)
    }
}

#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    derive_more::From,
    derive_more::AsRef,
    derive_more::Into,
    derive_more::Display,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// A name of the vector index in a db.
pub struct IndexName(String);

impl SerializeValue for IndexName {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> Result<WrittenCellProof<'b>, SerializationError> {
        <String as SerializeValue>::serialize(&self.0, typ, writer)
    }
}

#[derive(
    Clone, Debug, PartialEq, Eq, Hash, derive_more::From, derive_more::AsRef, derive_more::Display,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// A table name of the table with vectors in a db
pub struct TableName(String);

impl SerializeValue for TableName {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> Result<WrittenCellProof<'b>, SerializationError> {
        <String as SerializeValue>::serialize(&self.0, typ, writer)
    }
}

#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    Ord,
    PartialOrd,
    derive_more::From,
    derive_more::Into,
    derive_more::AsRef,
    derive_more::Display,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// Name of the column in a db table.
pub struct ColumnName(String);

impl SerializeValue for ColumnName {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> Result<WrittenCellProof<'b>, SerializationError> {
        <String as SerializeValue>::serialize(&self.0, typ, writer)
    }
}

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::AsRef,
    derive_more::From,
    derive_more::Display,
    PartialOrd,
)]
/// Dimensions of embeddings
pub struct Dimensions(NonZeroUsize);

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::AsRef,
    derive_more::From,
    derive_more::Display,
    derive_more::FromStr,
)]
/// Limit number of neighbors per graph node
pub struct Connectivity(usize);

impl Default for Connectivity {
    fn default() -> Self {
        Self(16)
    }
}

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::AsRef,
    derive_more::From,
    derive_more::Display,
    derive_more::FromStr,
)]
/// Control the recall of indexing
pub struct ExpansionAdd(usize);

impl Default for ExpansionAdd {
    fn default() -> Self {
        Self(128)
    }
}

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::AsRef,
    derive_more::From,
    derive_more::Display,
    derive_more::FromStr,
)]
/// Control the quality of the search
pub struct ExpansionSearch(usize);

impl Default for ExpansionSearch {
    fn default() -> Self {
        Self(64)
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Default, derive_more::From)]
pub enum SpaceType {
    Euclidean,
    #[default]
    Cosine,
    DotProduct,
    Hamming,
}

impl FromStr for SpaceType {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_uppercase().as_str() {
            "EUCLIDEAN" => Ok(Self::Euclidean),
            "COSINE" => Ok(Self::Cosine),
            "DOT_PRODUCT" => Ok(Self::DotProduct),
            "HAMMING" => Ok(Self::Hamming),
            _ => Err(anyhow::anyhow!("Unknown space type: {s}")),
        }
    }
}

impl Display for SpaceType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Euclidean => write!(f, "EUCLIDEAN"),
            Self::Cosine => write!(f, "COSINE"),
            Self::DotProduct => write!(f, "DOT_PRODUCT"),
            Self::Hamming => write!(f, "HAMMING"),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Default, derive_more::Display)]
/// Represents the quantization type for vectors.
///
/// Quantization is a process that reduces the precision of floating-point numbers,
/// which can lead to significant memory savings.
pub enum Quantization {
    /// 32-bit single-precision IEEE 754 floating-point.
    #[default]
    F32,
    /// 16-bit standard half-precision floating-point (IEEE 754).
    F16,
    /// 16-bit "Brain" floating-point.
    BF16,
    /// 8-bit signed integer.
    I8,
    /// 1-bit binary value (packed 8 per byte).
    B1,
}

impl FromStr for Quantization {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_uppercase().as_str() {
            "F32" => Ok(Self::F32),
            "F16" => Ok(Self::F16),
            "BF16" => Ok(Self::BF16),
            "I8" => Ok(Self::I8),
            "B1" => Ok(Self::B1),
            _ => Err(anyhow::anyhow!("Unknown quantization type: {s}")),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Default, derive_more::Display)]
/// A text analyzer a full-text index uses to split text into tokens.
pub enum Analyzer {
    #[default]
    #[display("standard")]
    Standard,
    #[display("english")]
    English,
    #[display("german")]
    German,
    #[display("french")]
    French,
    #[display("spanish")]
    Spanish,
    #[display("italian")]
    Italian,
    #[display("portuguese")]
    Portuguese,
    #[display("russian")]
    Russian,
    #[display("simple")]
    Simple,
    #[display("whitespace")]
    Whitespace,
}

impl FromStr for Analyzer {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "standard" => Ok(Self::Standard),
            "english" => Ok(Self::English),
            "german" => Ok(Self::German),
            "french" => Ok(Self::French),
            "spanish" => Ok(Self::Spanish),
            "italian" => Ok(Self::Italian),
            "portuguese" => Ok(Self::Portuguese),
            "russian" => Ok(Self::Russian),
            "simple" => Ok(Self::Simple),
            "whitespace" => Ok(Self::Whitespace),
            _ => Err(anyhow::anyhow!("Unknown analyzer: {s}")),
        }
    }
}

/// Parses the value of a boolean index option, ignoring letter case.
fn parse_bool_option(option: &str, value: &str) -> anyhow::Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(anyhow::anyhow!("Unknown {option} value: {value}")),
    }
}

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::Display,
    derive_more::AsRef,
    derive_more::From,
)]
/// Whether a full-text index stores token positions, which are required by phrase queries.
pub struct Positions(bool);

impl Default for Positions {
    fn default() -> Self {
        Self(true)
    }
}

impl FromStr for Positions {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_bool_option("positions", s).map(Self)
    }
}

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::Display,
    derive_more::AsRef,
    derive_more::From,
)]
/// Whether a pattern index distinguishes letter case. When false: values (documents) and
/// patterns are lowercased.
pub struct CaseSensitive(bool);

impl Default for CaseSensitive {
    fn default() -> Self {
        Self(true)
    }
}

impl FromStr for CaseSensitive {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_bool_option("case_sensitive", s).map(Self)
    }
}

impl CaseSensitive {
    /// Returns `text` lowercased when letter case is not distinguished, and as it is otherwise.
    pub(crate) fn fold(self, mut text: String) -> String {
        // Lowercases as tantivy's LowerCaser does. Unlike str::to_lowercase, it maps each character
        // on its own, so a final 'Σ' becomes 'σ' as elsewhere and 'ΑΣ%' matches 'ασα'.
        if self.0 {
            text
        } else if text.is_ascii() {
            text.make_ascii_lowercase();
            text
        } else {
            text.chars().flat_map(char::to_lowercase).collect()
        }
    }
}

#[derive(Clone, Copy, derive_more::AsRef, derive_more::Display, derive_more::From)]
/// Limit the number of search result
pub struct Limit(NonZeroUsize);

impl Default for Limit {
    fn default() -> Self {
        Self(NonZeroUsize::new(1).unwrap())
    }
}

/// A restriction provided in a CQL query for filtering ANN search results.
#[derive(Debug, PartialEq)]
pub enum Restriction {
    Eq {
        lhs: ColumnName,
        rhs: CqlValue,
    },
    In {
        lhs: ColumnName,
        rhs: Vec<CqlValue>,
    },
    Lt {
        lhs: ColumnName,
        rhs: CqlValue,
    },
    Lte {
        lhs: ColumnName,
        rhs: CqlValue,
    },
    Gt {
        lhs: ColumnName,
        rhs: CqlValue,
    },
    Gte {
        lhs: ColumnName,
        rhs: CqlValue,
    },
    EqTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<CqlValue>,
    },
    InTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<Vec<CqlValue>>,
    },
    LtTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<CqlValue>,
    },
    LteTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<CqlValue>,
    },
    GtTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<CqlValue>,
    },
    GteTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<CqlValue>,
    },
}

/// A filter to apply to an ANN search. It contains restrictions from a CQL query and a flag to
/// indicate whether ALLOW FILTERING was specified in the CQL query.
#[derive(Debug)]
pub struct Filter {
    pub restrictions: Vec<Restriction>,
    pub allow_filtering: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, derive_more::Display, derive_more::From)]
pub struct IndexVersion(Uuid);

impl IndexVersion {
    fn gregorian_ticks(&self) -> u64 {
        self.0
            .get_timestamp()
            .map(|ts| ts.to_gregorian().0)
            .unwrap_or(0)
    }
}

impl PartialOrd for IndexVersion {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for IndexVersion {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.gregorian_ticks().cmp(&other.gregorian_ticks())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
/// Vector-search-specific index configuration.
pub struct IndexOptionsVs {
    pub dimensions: Dimensions,
    pub connectivity: Connectivity,
    pub expansion_add: ExpansionAdd,
    pub expansion_search: ExpansionSearch,
    pub space_type: SpaceType,
    pub quantization: Quantization,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
/// Full-text-search-specific index configuration.
pub struct IndexOptionsFts {
    pub analyzer: Analyzer,
    pub positions: Positions,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
/// Pattern-specific index configuration.
pub struct IndexOptionsPattern {
    pub case_sensitive: CaseSensitive,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
/// Discriminates between index types.
pub enum IndexKind {
    Vs(IndexOptionsVs),
    Fts(IndexOptionsFts),
    Pattern(IndexOptionsPattern),
}

impl IndexKind {
    pub fn as_vs(&self) -> Option<&IndexOptionsVs> {
        match self {
            IndexKind::Vs(vs) => Some(vs),
            IndexKind::Fts(_) | IndexKind::Pattern(_) => None,
        }
    }

    pub fn as_fts(&self) -> Option<&IndexOptionsFts> {
        match self {
            IndexKind::Fts(fts) => Some(fts),
            IndexKind::Vs(_) | IndexKind::Pattern(_) => None,
        }
    }

    pub fn as_pattern(&self) -> Option<&IndexOptionsPattern> {
        match self {
            IndexKind::Pattern(pattern) => Some(pattern),
            IndexKind::Vs(_) | IndexKind::Fts(_) => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Information about an index
pub struct IndexMetadata {
    pub keyspace_name: KeyspaceName,
    pub index_name: IndexName,
    pub table_name: TableName,
    pub primary_key_columns: NonemptyArc<ColumnName>,
    pub partition_key_count: NonZeroUsize,
    pub target_columns: NonemptyArc<ColumnName>,
    pub partitioning: DbIndexPartitioning,
    pub filtering_columns: Arc<[ColumnName]>,
    /// For Alternator tables: the NativeType to decode each partition-key/
    /// filtering column with no real column in the table's CQL schema as
    /// (its value lives only in the ":attrs" map), derived from its
    /// declared DynamoDB type ("S", "N" or "B"). Empty for CQL-native
    /// tables and for columns that are real columns.
    pub alternator_attribute_types: Arc<BTreeMap<ColumnName, NativeType>>,
    pub version: IndexVersion,
    pub kind: IndexKind,
}

// Manual impl because `NativeType` (in `alternator_attribute_types`) doesn't
// implement `Hash`. Its variants are all fieldless, so hashing by
// `mem::discriminant` is exactly as precise as hashing the value itself.
impl std::hash::Hash for IndexMetadata {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.keyspace_name.hash(state);
        self.index_name.hash(state);
        self.table_name.hash(state);
        self.primary_key_columns.hash(state);
        self.partition_key_count.hash(state);
        self.target_columns.hash(state);
        self.partitioning.hash(state);
        self.filtering_columns.hash(state);
        self.alternator_attribute_types.len().hash(state);
        for (name, native_type) in self.alternator_attribute_types.iter() {
            name.hash(state);
            std::mem::discriminant(native_type).hash(state);
        }
        self.version.hash(state);
        self.kind.hash(state);
    }
}

impl IndexMetadata {
    pub fn key(&self) -> IndexKey {
        IndexKey::new(&self.keyspace_name, &self.index_name)
    }

    pub fn vs(&self) -> Option<&IndexOptionsVs> {
        self.kind.as_vs()
    }

    pub fn fts(&self) -> Option<&IndexOptionsFts> {
        self.kind.as_fts()
    }

    pub fn pattern(&self) -> Option<&IndexOptionsPattern> {
        self.kind.as_pattern()
    }

    /// The NativeType to treat `column` as, if it's a virtual Alternator
    /// attribute (see alternator_attribute_types) - None otherwise.
    pub fn alternator_native_type(&self, column: &ColumnName) -> Option<NativeType> {
        self.alternator_attribute_types.get(column).cloned()
    }

    fn discard_version(&self) -> Self {
        let mut copy = self.clone();
        copy.version = IndexVersion(Uuid::nil());
        copy
    }

    fn nonpk_partition_key_columns(&self) -> Option<impl Iterator<Item = &ColumnName>> {
        match &self.partitioning {
            DbIndexPartitioning::Global => None,
            DbIndexPartitioning::Local(pk_columns) => Some(
                pk_columns
                    .iter()
                    .filter(|col| !self.primary_key_columns.contains(col)),
            ),
        }
    }

    /// The subset of `filtering_columns` not already in `primary_key_columns`.
    /// Table::new() stores a primary-key column as Column::PrimaryKey, not a
    /// value slot, so it can't also be fetched/stored as a filtering column.
    fn nonpk_filtering_columns(&self) -> impl Iterator<Item = &ColumnName> {
        self.filtering_columns
            .iter()
            .filter(|col| !self.primary_key_columns.contains(col))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DbIndexPartitioning {
    Global,
    Local(NonemptyArc<ColumnName>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// The kind of custom index as declared in ScyllaDB index options.
pub enum DbIndexKind {
    VectorSearch,
    FullTextSearch,
    Pattern,
}

#[derive(Clone, Debug)]
pub struct DbCustomIndex {
    pub keyspace: KeyspaceName,
    pub index: IndexName,
    pub table: TableName,
    pub primary_key_columns: NonemptyArc<ColumnName>,
    pub partition_key_count: NonZeroUsize,
    pub target_columns: NonemptyArc<ColumnName>,
    pub partitioning: DbIndexPartitioning,
    pub filtering_columns: Arc<[ColumnName]>,
    /// See IndexMetadata::alternator_attribute_types.
    pub alternator_attribute_types: Arc<BTreeMap<ColumnName, NativeType>>,
    pub kind: DbIndexKind,
}

impl DbCustomIndex {
    pub fn key(&self) -> IndexKey {
        IndexKey::new(&self.keyspace, &self.index)
    }
}

/// A custom index present in the schema that Vector Store cannot serve.
#[derive(Clone, Debug)]
pub struct DbUnsupportedIndex {
    pub index: DbCustomIndex,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq)]
/// The indexed value read from a CDC row or full scan.
pub enum DbIndexedValue {
    Vector(Vector),
    Document(String),
    Filtering(CqlValue),
}

/// The operation read from a CDC row or full scan.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DbIndexedOperation {
    Upsert(NonemptyBox<Timestamped<DbIndexedValue>>),
    Delete(Timestamp),
}

/// A row read from a CDC row or full scan, containing the primary key and the operation.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DbIndexedRow {
    pub(crate) primary_key: PrimaryKey,
    pub(crate) operation: DbIndexedOperation,
}

#[derive(Debug, derive_more::Display)]
struct NonRetryable;

/// A query-related failure caused by the caller's input (an unparsable query, or a query
/// construct that this endpoint cannot process, wrong pattern, etc.).
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct QueryError(pub(crate) String);

pub fn block_on<Output>(threads: Option<usize>, f: impl AsyncFnOnce() -> Output) -> Output {
    let mut builder = match threads {
        Some(0) | None => Builder::new_multi_thread(),
        Some(1) => Builder::new_current_thread(),
        Some(threads) => {
            let mut builder = Builder::new_multi_thread();
            builder.worker_threads(threads);
            builder
        }
    };
    builder
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move { f().await })
}

pub async fn run(
    db_driver: impl DbDriver,
    config_receivers: ConfigReceivers,
) -> anyhow::Result<(Sender<HttpServer>, Sender<HttpServer>)> {
    let node_state = node_state::new().await;

    let config_rx = config_receivers.config.clone();
    let opensearch_addr = config_rx.borrow().opensearch_addr.clone();
    let diskann_backend = config_rx.borrow().diskann_backend;

    let internals = internals::new(db_driver.clone());
    let memory = memory::new(internals.clone(), config_rx.clone());
    let worker = worker::new();

    let vs_index_factory = if let Some(addr) = opensearch_addr {
        tracing::info!("Using OpenSearch index factory at {addr}");
        vs_index::new_index_factory_opensearch(addr, config_rx.clone())?
    } else if let Some(backend) = diskann_backend {
        tracing::info!("Using DiskANN index factory with the {backend:?} backend");
        vs_index::new_index_factory_diskann(config_rx.clone(), worker.clone(), memory.clone())?
    } else {
        tracing::info!("Using Usearch index factory");
        vs_index::new_index_factory_usearch(config_rx.clone(), worker.clone(), memory.clone())?
    };

    let metrics = Arc::new(Metrics::new());
    let db_actor = db::new(
        node_state.clone(),
        internals.clone(),
        config_rx,
        db_driver,
        Arc::clone(&metrics),
    )
    .await?;

    let index_engine_version = vs_index_factory.index_engine_version();
    let indexes = Arc::new(RwLock::new(Indexes::new()));
    let fts_index_factory = fts_index::new_fts_index_factory_tantivy(
        config_receivers.config.clone(),
        worker.clone(),
        memory.clone(),
    );
    let pattern_index_factory = pattern_index::new_factory_tantivy(worker, memory);
    let engine = engine::new(
        db_actor,
        engine::IndexFactories {
            vs: vs_index_factory,
            fts: fts_index_factory,
            pattern: pattern_index_factory,
        },
        node_state.clone(),
        metrics.clone(),
        Arc::clone(&indexes),
        config_receivers.config,
    )
    .await?;
    metrics::spawn_refresh(Arc::clone(&metrics), engine.downgrade());

    let main = httpserver::new(
        node_state.clone(),
        Arc::clone(&indexes),
        engine.clone(),
        metrics.clone(),
        internals.clone(),
        index_engine_version.clone(),
        config_receivers.http,
    )
    .await?;

    let mtls = httpserver::new(
        node_state,
        indexes,
        engine,
        metrics,
        internals,
        index_engine_version,
        config_receivers.mtls_http,
    )
    .await?;

    Ok((main, mtls))
}

pub fn new_db_driver() -> impl DbDriver {
    db_driver::new_scylla()
}

pub fn openapi() -> OpenApi {
    httproutes::api()
}

pub async fn wait_for_shutdown() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl-C handler");
    };
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await
    };
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Percentage {
    value: f64,
}

impl Percentage {
    pub(crate) fn get(&self) -> f64 {
        self.value
    }
}

impl TryFrom<f64> for Percentage {
    type Error = String;

    fn try_from(value: f64) -> Result<Self, Self::Error> {
        if !(0.0..=100.0).contains(&value) {
            Err(format!(
                "Percentage must be between 0 and 100, got: {value}"
            ))
        } else {
            Ok(Self { value })
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Progress {
    Done,
    InProgress(Percentage),
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn test_percentage_from_f64() {
        assert_eq!(Percentage::try_from(50.0).unwrap().get(), 50.0);
        assert!(Percentage::try_from(-1.0).is_err());
        assert!(Percentage::try_from(101.0).is_err());
        assert!(Percentage::try_from(0.0).is_ok());
        assert!(Percentage::try_from(100.0).is_ok());
    }

    #[test]
    fn analyzer_parses_every_value_scylladb_accepts() {
        for (text, expected) in [
            ("standard", Analyzer::Standard),
            ("english", Analyzer::English),
            ("german", Analyzer::German),
            ("french", Analyzer::French),
            ("spanish", Analyzer::Spanish),
            ("italian", Analyzer::Italian),
            ("portuguese", Analyzer::Portuguese),
            ("russian", Analyzer::Russian),
            ("simple", Analyzer::Simple),
            ("whitespace", Analyzer::Whitespace),
        ] {
            assert_eq!(text.parse::<Analyzer>().unwrap(), expected);
            assert_eq!(text.to_uppercase().parse::<Analyzer>().unwrap(), expected);
            assert_eq!(expected.to_string(), text);
        }
    }

    #[test]
    fn analyzer_rejects_unknown_value() {
        assert!("klingon".parse::<Analyzer>().is_err());
    }

    fn index_metadata_with_alternator_types(
        types: impl IntoIterator<Item = (&'static str, NativeType)>,
    ) -> IndexMetadata {
        IndexMetadata {
            keyspace_name: "alternator_ks".into(),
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
            version: IndexVersion(Uuid::new_v4()),
            kind: IndexKind::Vs(IndexOptionsVs {
                dimensions: NonZeroUsize::new(3).unwrap().into(),
                connectivity: Default::default(),
                expansion_add: Default::default(),
                expansion_search: Default::default(),
                space_type: SpaceType::Euclidean,
                quantization: Default::default(),
            }),
        }
    }

    #[test]
    fn alternator_native_type_none_for_unknown_column() {
        let metadata = index_metadata_with_alternator_types([("color", NativeType::Text)]);
        assert_eq!(metadata.alternator_native_type(&"size".into()), None);
    }

    #[test]
    fn alternator_native_type_returns_declared_type() {
        let metadata = index_metadata_with_alternator_types([("color", NativeType::Text)]);
        assert_eq!(
            metadata.alternator_native_type(&"color".into()),
            Some(NativeType::Text)
        );
    }

    #[test]
    fn analyzer_defaults_to_standard() {
        assert_eq!(Analyzer::default(), Analyzer::Standard);
    }

    #[test]
    fn positions_parses_booleans_case_insensitively() {
        assert!(*"true".parse::<Positions>().unwrap().as_ref());
        assert!(*"TRUE".parse::<Positions>().unwrap().as_ref());
        assert!(!*"false".parse::<Positions>().unwrap().as_ref());
        assert!(!*"False".parse::<Positions>().unwrap().as_ref());
        assert!("yes".parse::<Positions>().is_err());
    }

    #[test]
    fn positions_defaults_to_enabled() {
        assert!(*Positions::default().as_ref());
    }

    #[test]
    fn nonpk_filtering_columns_excludes_primary_key_columns() {
        let metadata = IndexMetadata {
            keyspace_name: "ks".into(),
            index_name: "idx".into(),
            table_name: "tbl".into(),
            // "pk" is the partition key, "ck" a clustering key.
            primary_key_columns: NonemptyArc::new(["pk", "ck"]).unwrap(),
            partition_key_count: NonZeroUsize::new(1).unwrap(),
            target_columns: NonemptyArc::new(["embedding"]).unwrap(),
            partitioning: DbIndexPartitioning::Local(NonemptyArc::new(["pk"]).unwrap()),
            // "ck" is also a primary-key column; "f" is a genuine value column.
            filtering_columns: Arc::new(["ck".into(), "f".into()]),
            alternator_attribute_types: Arc::new(BTreeMap::new()),
            version: Uuid::new_v4().into(),
            kind: IndexKind::Vs(IndexOptionsVs {
                dimensions: Dimensions(NonZeroUsize::new(3).unwrap()),
                connectivity: Default::default(),
                expansion_add: Default::default(),
                expansion_search: Default::default(),
                space_type: Default::default(),
                quantization: Default::default(),
            }),
        };

        let filtering_columns: Vec<_> = metadata.nonpk_filtering_columns().cloned().collect();
        assert_eq!(filtering_columns, vec!["f".into()]);
    }

    #[test]
    fn case_sensitive_parses_booleans_case_insensitively() {
        assert!("true".parse::<CaseSensitive>().unwrap().0);
        assert!("TRUE".parse::<CaseSensitive>().unwrap().0);
        assert!(!"false".parse::<CaseSensitive>().unwrap().0);
        assert!(!"False".parse::<CaseSensitive>().unwrap().0);
        assert!("yes".parse::<CaseSensitive>().is_err());
    }

    #[test]
    fn case_sensitive_defaults_to_enabled() {
        assert!(CaseSensitive::default().0);
    }
}
