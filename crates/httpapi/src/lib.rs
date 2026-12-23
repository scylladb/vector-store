/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use macros::ToEnumSchema;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use serde::de::Error;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use utoipa::PartialSchema;
use utoipa::ToSchema;
use utoipa::openapi::KnownFormat;
use utoipa::openapi::ObjectBuilder;
use utoipa::openapi::RefOr;
use utoipa::openapi::Schema;
use utoipa::openapi::SchemaFormat;
use utoipa::openapi::schema::Type;

#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    derive_more::From,
    derive_more::Into,
    derive_more::AsRef,
    serde::Serialize,
    serde::Deserialize,
    utoipa::ToSchema,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// Name of the column in a db table.
pub struct ColumnName(String);

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize, derive_more::From)]
/// Dimensions of embeddings
pub struct Dimensions(NonZeroUsize);

#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Data type and precision used for storing and processing vectors in the index.
pub enum DataType {
    /// 32-bit single-precision IEEE 754 floating-point.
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

#[derive(
    Copy,
    Clone,
    Debug,
    PartialEq,
    PartialOrd,
    serde::Deserialize,
    derive_more::Deref,
    derive_more::AsRef,
    derive_more::From,
    derive_more::Into,
    utoipa::ToSchema,
)]
/// Distance between vectors measured using the distance function defined while creating the index.
pub struct Distance(f32);

impl Serialize for Distance {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serialize_saturated_f32(self.0, serializer)
    }
}

#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Information about an index: its keyspace, name, creation options, and the status it currently reports.
pub struct IndexInfo {
    pub keyspace: KeyspaceName,
    pub index: IndexName,
    pub options: IndexOptions,
    pub status: IndexStatus,
    pub count: usize,
    /// Progress of the initial full table scan that backfills the index,
    /// expressed as a percentage in the range `0.0..=100.0`. This reflects
    /// only how far the full scan has advanced; it is not a source of truth
    /// for the index state. The `status` field is authoritative: an index
    /// reporting `SERVING` is serving regardless of `build_progress`, which
    /// may not reach `100.0` (e.g. if some scan ranges failed).
    #[schema(minimum = 0, maximum = 100)]
    pub build_progress: f64,
}

impl IndexInfo {
    pub fn new(keyspace: &str, index: &str) -> Self {
        IndexInfo {
            keyspace: String::from(keyspace).into(),
            index: String::from(index).into(),
            options: IndexOptions::Vector(VectorIndexOptions {
                dimensions: 3,
                maximum_node_connections: 16,
                construction_beam_width: 128,
                search_beam_width: 64,
                similarity_function: SimilarityFunction::Euclidean,
                quantization: DataType::F32,
            }),
            status: IndexStatus::Initializing,
            count: 0,
            build_progress: 0.0,
        }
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
    derive_more::Into,
    derive_more::AsRef,
    serde::Serialize,
    serde::Deserialize,
    derive_more::Display,
    utoipa::ToSchema,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// A name of the vector index in a db.
pub struct IndexName(String);

#[derive(ToEnumSchema, serde::Deserialize, serde::Serialize, PartialEq, Debug)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
/// Operational status of the vector index.
pub enum IndexStatus {
    /// The index has been discovered and is being initialized.
    Initializing,
    /// The index is performing the initial full scan of the underlying table to populate the index.
    Bootstrapping,
    /// The index has completed the initial table scan. It is now monitoring the database for changes.
    Serving,
    /// The index exists in ScyllaDB, but Vector Store cannot serve it.
    Unsupported,
}

#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
/// Similarity function used to compare vectors, as set at index creation.
pub enum SimilarityFunction {
    /// Euclidean (L2) distance.
    Euclidean,
    /// Cosine similarity.
    Cosine,
    /// Dot product.
    DotProduct,
    /// Hamming distance.
    Hamming,
}

#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Options a vector index was created with.
pub struct VectorIndexOptions {
    /// Dimensionality of the indexed vectors.
    pub dimensions: usize,
    /// Maximum number of neighbor connections per graph node.
    pub maximum_node_connections: usize,
    /// Beam width used while building the index.
    pub construction_beam_width: usize,
    /// Beam width used while searching.
    pub search_beam_width: usize,
    /// Similarity function used to compare vectors.
    pub similarity_function: SimilarityFunction,
    /// Quantization applied to stored vectors.
    pub quantization: DataType,
}

#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Options a full-text index was created with.
pub struct FulltextIndexOptions {
    /// Text analyzer used for tokenization.
    pub analyzer: String,
    /// Whether token positions are stored, enabling phrase queries.
    pub positions: bool,
}

#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Options a pattern index was created with.
pub struct PatternIndexOptions {
    /// Whether matching distinguishes letter case.
    pub case_sensitive: bool,
}

#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
#[serde(tag = "type", rename_all = "lowercase")]
/// Options an index was created with, tagged with the index's type.
pub enum IndexOptions {
    /// Vector search index options.
    Vector(VectorIndexOptions),
    /// Full-text search index options.
    Fulltext(FulltextIndexOptions),
    /// Pattern index options.
    Pattern(PatternIndexOptions),
}

#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
#[serde(tag = "reason", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IndexNotReadyReason {
    NodeBootstrapping,
    IndexBuilding { message: String },
}

/// The 503 response shared by the ANN and BM25 search endpoints when the index
/// is not ready to serve requests.
#[derive(utoipa::ToResponse)]
#[response(
    description = "Service Unavailable. The index is not ready to serve requests. \
The body is a JSON object with a 'reason' field: \
'NODE_BOOTSTRAPPING' when the node has not yet finished its startup sequence; \
'INDEX_BUILDING' (with a 'message' field) when the node is healthy but this index is still being constructed.",
    content_type = "application/json"
)]
pub struct IndexNotReadyResponse(#[allow(dead_code)] IndexNotReadyReason);

#[derive(serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
pub struct InfoResponse {
    /// Information about the underlying search engine.
    pub engine: String,
    /// The name of the Vector Store indexing service.
    pub service: String,
    /// The version of the Vector Store indexing service.
    pub version: String,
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
    serde::Deserialize,
    serde::Serialize,
    utoipa::ToSchema,
)]
#[from(String, &String, &str)]
#[as_ref(str)]
/// A keyspace name in a db.
pub struct KeyspaceName(String);

#[derive(
    Clone,
    Copy,
    serde::Serialize,
    serde::Deserialize,
    derive_more::AsRef,
    derive_more::Display,
    derive_more::From,
    derive_more::Into,
)]
/// Limit the number of search result
pub struct Limit(NonZeroUsize);

/// The largest `LIMIT` that ScyllaDB accepts in a search.
const MAX_QUERY_LIMIT: usize = 1000;

/// The largest limit of an ANN request. ScyllaDB multiplies the `LIMIT` of the query by the
/// `oversampling` option of the index, which is at most 100.
pub const MAX_ANN_LIMIT: usize = 100 * MAX_QUERY_LIMIT;

/// The largest limit of a BM25 request.
pub const MAX_BM25_LIMIT: usize = MAX_QUERY_LIMIT;

/// The largest limit of a LIKE request.
pub const MAX_LIKE_LIMIT: usize = MAX_QUERY_LIMIT;

fn ann_limit<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Limit, D::Error> {
    limit_up_to(MAX_ANN_LIMIT, deserializer)
}

fn bm25_limit<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Limit, D::Error> {
    limit_up_to(MAX_BM25_LIMIT, deserializer)
}

fn like_limit<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Limit, D::Error> {
    limit_up_to(MAX_LIKE_LIMIT, deserializer)
}

/// Vector and full-text indexes allocate room for `limit` results before they search, so an
/// unbounded one could abort the process.
fn limit_up_to<'de, D: Deserializer<'de>>(max: usize, deserializer: D) -> Result<Limit, D::Error> {
    let limit = Limit::deserialize(deserializer)?;
    if limit.0.get() > max {
        return Err(D::Error::custom(format!(
            "limit {limit} is greater than the maximum of {max}"
        )));
    }
    Ok(limit)
}

impl ToSchema for Limit {
    fn name() -> Cow<'static, str> {
        Cow::Borrowed("Limit")
    }
}

impl PartialSchema for Limit {
    fn schema() -> RefOr<Schema> {
        ObjectBuilder::new()
            .schema_type(Type::Integer)
            .format(Some(SchemaFormat::KnownFormat(KnownFormat::Int32)))
            .minimum(Some(1))
            .into()
    }
}

impl Default for Limit {
    fn default() -> Self {
        Self(NonZeroUsize::new(1).unwrap())
    }
}

#[derive(ToEnumSchema, serde::Deserialize, serde::Serialize, PartialEq, Debug)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
/// Operational status of the Vector Store indexing service.
pub enum NodeStatus {
    /// The node is starting up.
    Initializing,
    /// The node is establishing a connection to ScyllaDB.
    ConnectingToDb,
    /// The node is discovering available vector indexes in ScyllaDB.
    Bootstrapping,
    /// The node has completed the initial database scan and built the indexes defined at that time. It is now monitoring the database for changes.
    Serving,
}

/// A filter used in ANN search requests.
#[derive(serde::Deserialize, serde::Serialize, utoipa::ToSchema, Clone)]
pub struct PostIndexAnnFilter {
    /// A list of filter restrictions.
    pub restrictions: Vec<PostIndexAnnRestriction>,

    /// Indicates whether 'ALLOW FILTERING' was specified in the Cql query.
    #[serde(default)]
    pub allow_filtering: bool,
}

/// A filter restriction used in ANN search requests.
#[derive(serde::Deserialize, serde::Serialize, utoipa::ToSchema, Clone)]
#[serde(tag = "type")]
pub enum PostIndexAnnRestriction {
    #[serde(rename = "==")]
    Eq { lhs: ColumnName, rhs: Value },
    #[serde(rename = "IN")]
    In { lhs: ColumnName, rhs: Vec<Value> },
    #[serde(rename = "<")]
    Lt { lhs: ColumnName, rhs: Value },
    #[serde(rename = "<=")]
    Lte { lhs: ColumnName, rhs: Value },
    #[serde(rename = ">")]
    Gt { lhs: ColumnName, rhs: Value },
    #[serde(rename = ">=")]
    Gte { lhs: ColumnName, rhs: Value },
    #[serde(rename = "()==()")]
    EqTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<Value>,
    },
    #[serde(rename = "()IN()")]
    InTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<Vec<Value>>,
    },
    #[serde(rename = "()<()")]
    LtTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<Value>,
    },
    #[serde(rename = "()<=()")]
    LteTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<Value>,
    },
    #[serde(rename = "()>()")]
    GtTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<Value>,
    },
    #[serde(rename = "()>=()")]
    GteTuple {
        lhs: Vec<ColumnName>,
        rhs: Vec<Value>,
    },
}

#[derive(serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
pub struct PostIndexAnnRequest {
    pub vector: Vector,
    pub filter: Option<PostIndexAnnFilter>,
    /// The maximum number of results, at most 100000.
    #[serde(default, deserialize_with = "ann_limit")]
    pub limit: Limit,
    /// By default, the query may be routed to a different, better-matching index on the same column. Set to `false` to force the query to be served by exactly the index named in the URL.
    #[serde(default = "default_routing")]
    pub routing: bool,
    /// Column names whose stored values should be returned alongside the primary keys. A column the index doesn't track comes back as null for every row, the same as a tracked column with no stored value for a given row. Empty (the default) means return no column values. The index's own target column - the one holding the vector - may also be requested: no value for it is stored, so it is reconstructed from the index as an array of numbers, in the index's quantization (32-bit floats by default) rather than necessarily the values originally written. Only the usearch index can do this; the other index types reject a request for their target column.
    #[serde(default)]
    pub return_columns: Vec<ColumnName>,
}

fn default_routing() -> bool {
    true
}

#[derive(serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
pub struct PostIndexAnnResponse {
    pub primary_keys: HashMap<ColumnName, Vec<Value>>,
    pub distances: Vec<Distance>,
    pub similarity_scores: Vec<SimilarityScore>,
    /// Per-column stored values for the columns requested in `return_columns`. Each entry maps a column name to a Vec of `Option<Value>` — one entry per returned nearest neighbour, in the same order as `primary_keys`. `None` means the value was not present for that row (e.g. the attribute did not exist when the row was indexed, or the column isn't tracked by the index). Absent when `return_columns` was empty.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub column_values: HashMap<ColumnName, Vec<Option<Value>>>,
}

#[derive(Copy, Clone, Debug, serde::Deserialize, derive_more::From, utoipa::ToSchema)]
#[from(f32)]
/// Similarity score between vectors derived from the distance. Higher score means more similar.
pub struct SimilarityScore(f32);

impl Serialize for SimilarityScore {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serialize_saturated_f32(self.0, serializer)
    }
}

fn serialize_saturated_f32<S>(value: f32, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let value = if value == f32::INFINITY {
        f32::MAX
    } else if value == f32::NEG_INFINITY {
        f32::MIN
    } else {
        value
    };
    serializer.serialize_f32(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ann_request(limit: usize) -> serde_json::Result<PostIndexAnnRequest> {
        serde_json::from_value(serde_json::json!({"vector": [1.0], "limit": limit}))
    }

    fn bm25_request(limit: usize) -> serde_json::Result<PostIndexBm25Request> {
        serde_json::from_value(serde_json::json!({"query": "fox", "limit": limit}))
    }

    fn like_request(limit: usize) -> serde_json::Result<PostIndexLikeRequest> {
        serde_json::from_value(serde_json::json!({"pattern": "%fox%", "limit": limit}))
    }

    #[test]
    fn limit_is_accepted_up_to_the_maximum_of_the_request() {
        // ScyllaDB sends 100000 for LIMIT 1000 on an index with oversampling 100.
        assert_eq!(ann_request(100_000).unwrap().limit.0.get(), 100_000);
        assert_eq!(bm25_request(1000).unwrap().limit.0.get(), 1000);
        assert_eq!(like_request(1000).unwrap().limit.0.get(), 1000);
    }

    #[test]
    fn limit_of_zero_or_over_the_maximum_of_the_request_is_rejected() {
        for limit in [0, 100_001, usize::MAX] {
            assert!(ann_request(limit).is_err(), "ann {limit}");
        }
        for limit in [0, 1001, usize::MAX] {
            assert!(bm25_request(limit).is_err(), "bm25 {limit}");
            assert!(like_request(limit).is_err(), "like {limit}");
        }
    }

    #[test]
    fn missing_limit_is_the_default() {
        let request: PostIndexBm25Request =
            serde_json::from_value(serde_json::json!({"query": "fox"})).unwrap();

        assert_eq!(request.limit.0, Limit::default().0);
    }

    #[test]
    fn non_finite_ann_values_serialize_as_f32_max() {
        let json = serde_json::to_value(PostIndexAnnResponse {
            primary_keys: HashMap::new(),
            distances: vec![
                Distance::from(f32::INFINITY),
                Distance::from(f32::NEG_INFINITY),
                Distance::from(1.5),
            ],
            similarity_scores: vec![
                SimilarityScore::from(f32::INFINITY),
                SimilarityScore::from(f32::NEG_INFINITY),
                SimilarityScore::from(0.5),
            ],
            column_values: HashMap::new(),
        })
        .unwrap();

        let distances: Vec<f32> = json["distances"]
            .as_array()
            .unwrap()
            .iter()
            .map(|distance| serde_json::from_value(distance.clone()).unwrap())
            .collect();
        let similarity_scores: Vec<f32> = json["similarity_scores"]
            .as_array()
            .unwrap()
            .iter()
            .map(|score| serde_json::from_value(score.clone()).unwrap())
            .collect();

        assert_eq!(distances, vec![f32::MAX, -f32::MAX, 1.5]);
        assert_eq!(similarity_scores, vec![f32::MAX, -f32::MAX, 0.5]);
    }

    #[test]
    fn highlight_request_parses_query_and_documents() {
        let request: PostIndexHighlightRequest =
            serde_json::from_str(r#"{"query":"fox","documents":["the quick brown fox jumps","a completely different fox story"]}"#).unwrap();

        assert_eq!(request.query, "fox");
        assert_eq!(
            request.documents,
            vec![
                "the quick brown fox jumps",
                "a completely different fox story"
            ]
        );
    }
}

#[derive(
    Clone,
    Debug,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    derive_more::AsRef,
    derive_more::From,
    derive_more::Into,
    utoipa::ToSchema,
)]
/// The vector to use for the Approximate Nearest Neighbor search. The format of data must match the data_type of the index.
pub struct Vector(Vec<f32>);

#[derive(serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Request body for full-text search.
pub struct PostIndexBm25Request {
    /// The text query to search for.
    pub query: String,
    /// The maximum number of results, at most 1000.
    #[serde(default, deserialize_with = "bm25_limit")]
    pub limit: Limit,
}

#[derive(serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Response for full-text search.
pub struct PostIndexBm25Response {
    pub primary_keys: HashMap<ColumnName, Vec<Value>>,
    pub scores: Vec<f32>,
}

#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Request body for highlighting.
pub struct PostIndexHighlightRequest {
    /// The text query whose terms should be marked in the documents. It has to come before `documents`, since the Vector Store reads the body as a stream.
    pub query: String,
    /// The documents to highlight.
    pub documents: Vec<String>,
}

#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Response for highlighting.
pub struct PostIndexHighlightResponse {
    /// The highlighted documents. Each document is a string of text with the query terms marked.
    pub highlights: Vec<Option<String>>,
}

#[derive(serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Request body for LIKE search.
pub struct PostIndexLikeRequest {
    /// The text pattern to search for.
    pub pattern: String,
    /// The maximum number of results, at most 1000.
    #[serde(default, deserialize_with = "like_limit")]
    pub limit: Limit,
}

#[derive(serde::Deserialize, serde::Serialize, utoipa::ToSchema)]
/// Response for LIKE search.
pub struct PostIndexLikeResponse {
    pub primary_keys: HashMap<ColumnName, Vec<Value>>,
}
