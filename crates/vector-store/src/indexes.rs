/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::ColumnName;
use crate::DbIndexPartitioning;
use crate::IndexKey;
use crate::IndexKind;
use crate::IndexMetadata;
use crate::IndexVersion;
use crate::KeyspaceName;
use crate::NonemptyArc;
use crate::NonemptyIteratorExt;
use crate::Progress;
use crate::TableName;
use crate::db_index::DbIndex;
use crate::db_index::DbIndexExt;
use crate::fts_index::FtsIndex;
use crate::monitor_items::MonitorItems;
use crate::node_state::IndexStatus;
use crate::pattern_index::PatternIndex;
use crate::vs_index::VsIndexSearch;
use scylla::cluster::metadata::NativeType;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::debug;

/// Indicates whether an index requires server-side filtering for a given query.
///
/// Used by routing to rank candidate indexes: an index that needs no filtering
/// (all restriction columns are covered by the partition key or filtering columns)
/// is preferred over one that still needs filtering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NeedsFiltering {
    /// All restriction columns are covered by the index partition key
    /// or filtering columns - no extra filtering needed.
    No,
    /// This many restriction columns are not covered by the partition key
    /// or filtering columns and require server-side filtering.
    Yes(usize),
}

impl PartialOrd for NeedsFiltering {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for NeedsFiltering {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (NeedsFiltering::No, NeedsFiltering::No) => std::cmp::Ordering::Equal,
            (NeedsFiltering::No, NeedsFiltering::Yes(_)) => std::cmp::Ordering::Greater,
            (NeedsFiltering::Yes(_), NeedsFiltering::No) => std::cmp::Ordering::Less,
            (NeedsFiltering::Yes(a), NeedsFiltering::Yes(b)) => b.cmp(a),
        }
    }
}

/// Key for grouping indexes that can be routed between each other
/// (i.e., indexes of the same kind over the same keyspace, table, and target column).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct RoutingGroupKey {
    kind: std::mem::Discriminant<IndexKind>,
    keyspace: KeyspaceName,
    table: TableName,
    columns: NonemptyArc<ColumnName>,
}

impl From<&IndexMetadata> for RoutingGroupKey {
    fn from(metadata: &IndexMetadata) -> Self {
        Self {
            kind: std::mem::discriminant(&metadata.kind),
            keyspace: metadata.keyspace_name.clone(),
            table: metadata.table_name.clone(),
            columns: metadata.target_columns.clone(),
        }
    }
}

/// What routing needs to know about a kind of index.
pub(crate) trait RowFiltering {
    /// The columns an index can filter rows by. Empty when it has none.
    fn filtering_columns(&self) -> &[ColumnName];
}

pub(crate) struct IndexEntry<I, D = ()> {
    index: mpsc::Sender<I>,
    _monitor: mpsc::Sender<MonitorItems>,
    db_index: mpsc::Sender<DbIndex>,
    status: IndexStatus,
    progress: Progress,
    primary_key_columns: NonemptyArc<ColumnName>,
    routing_group: RoutingGroupKey,
    partitioning: DbIndexPartitioning,
    version: IndexVersion,
    data: D,
}

impl<I, D: std::fmt::Debug> std::fmt::Debug for IndexEntry<I, D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexEntry")
            .field("status", &self.status)
            .field("progress", &self.progress)
            .field("data", &self.data)
            .finish_non_exhaustive()
    }
}

pub(crate) type VsIndexEntry = IndexEntry<VsIndexSearch, VsIndexData>;
pub(crate) type FtsIndexEntry = IndexEntry<FtsIndex, FtsIndexData>;
pub(crate) type PatternIndexEntry = IndexEntry<PatternIndex, PatternIndexData>;

#[derive(Clone, Debug)]
pub(crate) struct VsIndexData {
    pub(crate) filtering_columns: NonemptyArc<ColumnName>,
    pub(crate) table_columns: Arc<HashMap<ColumnName, NativeType>>,
    options: crate::IndexOptionsVs,
}

#[derive(Clone, Debug)]
pub(crate) struct FtsIndexData {
    options: crate::IndexOptionsFts,
}

#[derive(Clone, Debug)]
pub(crate) struct PatternIndexData {
    options: crate::IndexOptionsPattern,
}

impl RowFiltering for VsIndexData {
    fn filtering_columns(&self) -> &[ColumnName] {
        self.filtering_columns.as_slice()
    }
}

impl RowFiltering for FtsIndexData {
    fn filtering_columns(&self) -> &[ColumnName] {
        &[]
    }
}

impl RowFiltering for PatternIndexData {
    fn filtering_columns(&self) -> &[ColumnName] {
        &[]
    }
}

impl<I, D> IndexEntry<I, D> {
    pub(crate) fn index(&self) -> &mpsc::Sender<I> {
        &self.index
    }

    pub(crate) fn db_index(&self) -> mpsc::Sender<DbIndex> {
        self.db_index.clone()
    }

    pub(crate) fn progress(&self) -> Progress {
        self.progress
    }

    pub(crate) fn set_progress(&mut self, progress: Progress) {
        self.progress = progress;
    }

    pub(crate) fn status(&self) -> IndexStatus {
        self.status
    }

    pub(crate) fn set_status(&mut self, status: IndexStatus) {
        self.status = status;
    }
}

impl VsIndexEntry {
    pub(crate) async fn new(
        index: mpsc::Sender<VsIndexSearch>,
        monitor: mpsc::Sender<MonitorItems>,
        db_index: mpsc::Sender<DbIndex>,
        metadata: IndexMetadata,
    ) -> anyhow::Result<Self> {
        let routing_group = RoutingGroupKey::from(&metadata);
        let options = metadata
            .vs()
            .ok_or_else(|| {
                anyhow::anyhow!("add_index_vs must be called with a vector-search index")
            })?
            .clone();
        let filtering_columns = metadata
            .primary_key_columns
            .iter()
            .chain(metadata.nonpk_partition_key_columns().into_iter().flatten())
            .chain(metadata.filtering_columns.iter())
            .cloned()
            .collect_nonempty_arc()
            .expect("primary key columns are always non-empty");
        let table_columns = db_index.get_table_columns().await;
        let progress = db_index.full_scan_progress().await;
        Ok(Self {
            index,
            _monitor: monitor,
            db_index,
            status: IndexStatus::Initializing,
            progress,
            primary_key_columns: metadata.primary_key_columns,
            routing_group,
            partitioning: metadata.partitioning,
            version: metadata.version,
            data: VsIndexData {
                filtering_columns,
                table_columns,
                options,
            },
        })
    }

    pub(crate) fn options(&self) -> &crate::IndexOptionsVs {
        &self.data.options
    }
}

impl<I, D: RowFiltering> IndexEntry<I, D> {
    /// Computes a routing score for an index given the query's restriction columns.
    ///
    /// Returns `None` when the index cannot serve the query at all. This happens
    /// when a local index's partition key columns are not all present in the
    /// equality restrictions, or when any non-partition-key restriction column is
    /// not in the index's filtering columns.
    ///
    /// Returns `Some(NeedsFiltering)` otherwise, indicating how many restriction
    /// columns still require index-level filtering (via filtering columns).
    fn score_index(
        &self,
        equality_columns: &[ColumnName],
        range_columns: &[ColumnName],
    ) -> Option<NeedsFiltering> {
        let uncovered = match &self.partitioning {
            DbIndexPartitioning::Global => equality_columns.len() + range_columns.len(),
            DbIndexPartitioning::Local(pk_columns) => {
                if !pk_columns.iter().all(|col| equality_columns.contains(col)) {
                    return None;
                }
                equality_columns.len() - pk_columns.len().get() + range_columns.len()
            }
        };
        if uncovered == 0 {
            return Some(NeedsFiltering::No);
        }

        let filtering_columns = self.data.filtering_columns();
        equality_columns
            .iter()
            .chain(range_columns.iter())
            .all(|col| filtering_columns.contains(col))
            .then_some(NeedsFiltering::Yes(uncovered))
    }
}

impl FtsIndexEntry {
    pub(crate) async fn new(
        metadata: IndexMetadata,
        index: mpsc::Sender<FtsIndex>,
        monitor: mpsc::Sender<MonitorItems>,
        db_index: mpsc::Sender<DbIndex>,
    ) -> anyhow::Result<Self> {
        let routing_group = RoutingGroupKey::from(&metadata);
        let options = *metadata.fts().ok_or_else(|| {
            anyhow::anyhow!("add_index_fts must be called with a fulltext-search index")
        })?;
        let progress = db_index.full_scan_progress().await;
        Ok(Self {
            index,
            _monitor: monitor,
            db_index,
            status: IndexStatus::Initializing,
            progress,
            primary_key_columns: metadata.primary_key_columns,
            routing_group,
            partitioning: metadata.partitioning,
            version: metadata.version,
            data: FtsIndexData { options },
        })
    }

    pub(crate) fn options(&self) -> &crate::IndexOptionsFts {
        &self.data.options
    }
}

impl PatternIndexEntry {
    pub(crate) async fn new(
        metadata: IndexMetadata,
        index: mpsc::Sender<PatternIndex>,
        monitor: mpsc::Sender<MonitorItems>,
        db_index: mpsc::Sender<DbIndex>,
    ) -> anyhow::Result<Self> {
        let routing_group = RoutingGroupKey::from(&metadata);
        let options = *metadata.pattern().ok_or_else(|| {
            anyhow::anyhow!("PatternIndexEntry::new must be called with a pattern index")
        })?;
        let progress = db_index.full_scan_progress().await;
        Ok(Self {
            index,
            _monitor: monitor,
            db_index,
            status: IndexStatus::Initializing,
            progress,
            primary_key_columns: metadata.primary_key_columns,
            routing_group,
            partitioning: metadata.partitioning,
            version: metadata.version,
            data: PatternIndexData { options },
        })
    }

    pub(crate) fn options(&self) -> &crate::IndexOptionsPattern {
        &self.data.options
    }
}

/// Result of routing a query to the best matching index of its kind.
pub(crate) enum BestIndexState<I, D> {
    /// The requested index does not exist at all.
    NotFound,
    /// The requested index exists but no serving candidate was found.
    NotServing(Progress),
    /// Serving candidates exist but none can handle a query with the given restrictions
    NoMatchingIndex,
    /// A serving candidate was found.
    Serving(BestIndex<I, D>),
}

pub(crate) struct BestIndex<I, D> {
    pub(crate) key: IndexKey,
    pub(crate) index: mpsc::Sender<I>,
    pub(crate) primary_key_columns: NonemptyArc<ColumnName>,
    pub(crate) data: D,
    pub(crate) needs_filtering: NeedsFiltering,
}

/// An index present in the schema that Vector Store skipped at discovery.
#[derive(Debug)]
pub(crate) struct UnsupportedIndexEntry {
    pub(crate) kind: IndexKind,
    pub(crate) reason: String,
}

/// Storage for all active indexes and map of routing group to the set of index keys that belong to it.
#[derive(Debug)]
pub(crate) struct Indexes {
    vs_entries: HashMap<IndexKey, VsIndexEntry>,
    fts_entries: HashMap<IndexKey, FtsIndexEntry>,
    pattern_entries: HashMap<IndexKey, PatternIndexEntry>,
    routing: HashMap<RoutingGroupKey, Vec<IndexKey>>,
    unsupported: HashMap<IndexKey, UnsupportedIndexEntry>,
}

impl Indexes {
    pub(crate) fn new() -> Self {
        Self {
            vs_entries: HashMap::new(),
            fts_entries: HashMap::new(),
            pattern_entries: HashMap::new(),
            routing: HashMap::new(),
            unsupported: HashMap::new(),
        }
    }

    pub(crate) fn get_vs(&self, key: &IndexKey) -> Option<&VsIndexEntry> {
        self.vs_entries.get(key)
    }

    pub(crate) fn get_vs_mut(&mut self, key: &IndexKey) -> Option<&mut VsIndexEntry> {
        self.vs_entries.get_mut(key)
    }

    pub(crate) fn get_fts(&self, key: &IndexKey) -> Option<&FtsIndexEntry> {
        self.fts_entries.get(key)
    }

    pub(crate) fn get_fts_mut(&mut self, key: &IndexKey) -> Option<&mut FtsIndexEntry> {
        self.fts_entries.get_mut(key)
    }

    pub(crate) fn get_pattern(&self, key: &IndexKey) -> Option<&PatternIndexEntry> {
        self.pattern_entries.get(key)
    }

    pub(crate) fn get_pattern_mut(&mut self, key: &IndexKey) -> Option<&mut PatternIndexEntry> {
        self.pattern_entries.get_mut(key)
    }

    pub(crate) fn contains_key(&self, key: &IndexKey) -> bool {
        self.vs_entries.contains_key(key)
            || self.fts_entries.contains_key(key)
            || self.pattern_entries.contains_key(key)
    }

    pub(crate) fn insert_vs(&mut self, key: IndexKey, entry: VsIndexEntry) {
        let routing_group = entry.routing_group.clone();
        self.vs_entries.insert(key.clone(), entry);
        self.routing.entry(routing_group).or_default().push(key);
    }

    pub(crate) fn insert_fts(&mut self, key: IndexKey, entry: FtsIndexEntry) {
        let routing_group = entry.routing_group.clone();
        self.fts_entries.insert(key.clone(), entry);
        self.routing.entry(routing_group).or_default().push(key);
    }

    pub(crate) fn insert_pattern(&mut self, key: IndexKey, entry: PatternIndexEntry) {
        let routing_group = entry.routing_group.clone();
        self.pattern_entries.insert(key.clone(), entry);
        self.routing.entry(routing_group).or_default().push(key);
    }

    pub(crate) fn remove(&mut self, key: &IndexKey) -> bool {
        let routing_group = if let Some(entry) = self.vs_entries.remove(key) {
            entry.routing_group
        } else if let Some(entry) = self.fts_entries.remove(key) {
            entry.routing_group
        } else if let Some(entry) = self.pattern_entries.remove(key) {
            entry.routing_group
        } else {
            return false;
        };
        if let Entry::Occupied(mut e) = self.routing.entry(routing_group) {
            e.get_mut().retain(|k| k != key);
            if e.get().is_empty() {
                e.remove();
            }
        }
        true
    }

    pub(crate) fn get_unsupported(&self, key: &IndexKey) -> Option<&UnsupportedIndexEntry> {
        self.unsupported.get(key)
    }

    pub(crate) fn set_unsupported(
        &mut self,
        unsupported: HashMap<IndexKey, UnsupportedIndexEntry>,
    ) {
        self.unsupported = unsupported;
    }

    pub(crate) fn iter_vs(&self) -> impl Iterator<Item = (&IndexKey, &VsIndexEntry)> {
        self.vs_entries.iter()
    }

    pub(crate) fn iter_fts(&self) -> impl Iterator<Item = (&IndexKey, &FtsIndexEntry)> {
        self.fts_entries.iter()
    }

    pub(crate) fn iter_pattern(&self) -> impl Iterator<Item = (&IndexKey, &PatternIndexEntry)> {
        self.pattern_entries.iter()
    }

    pub(crate) fn iter_unsupported(
        &self,
    ) -> impl Iterator<Item = (&IndexKey, &UnsupportedIndexEntry)> {
        self.unsupported.iter()
    }

    /// Determines the index to route a query to, given a requested `IndexKey`.
    ///
    /// When `routing` is `true`, ensures queries are routed to the most
    /// up-to-date and best-matching index by applying the following logic:
    ///
    /// 1. Returns `NotFound` if the requested index key does not exist.
    /// 2. Identifies all candidate indexes within the same routing group
    ///    (i.e., sharing the same keyspace, table, and target column).
    /// 3. Filters out candidates whose `score_index` returns `None` (invalid).
    /// 4. Narrows down the remaining candidates to those that are actively serving.
    /// 5. Picks the candidate with the highest score, breaking ties by
    ///    the newest `IndexVersion`.
    /// 6. Returns `NotServing` if no candidate meets the criteria.
    ///
    /// When `routing` is `false`, the only candidate considered is the
    /// requested index itself - the query is served by exactly the named
    /// index, or not at all.
    fn best_index_in<I, D: RowFiltering + Clone>(
        &self,
        entries: &HashMap<IndexKey, IndexEntry<I, D>>,
        key: &IndexKey,
        equality_columns: &[ColumnName],
        range_columns: &[ColumnName],
        routing: bool,
    ) -> BestIndexState<I, D> {
        let Some(requested_entry) = entries.get(key) else {
            return BestIndexState::NotFound;
        };
        let candidates: &[IndexKey] = if routing {
            self.routing
                .get(&requested_entry.routing_group)
                .expect("routing_map must contain group for every index in indexes")
        } else {
            std::slice::from_ref(key)
        };

        let routed_key = candidates
            .iter()
            .filter_map(|key| entries.get(key).map(|entry| (key, entry)))
            .filter(|(_, entry)| entry.status == IndexStatus::Serving)
            .filter_map(|(key, entry)| {
                entry
                    .score_index(equality_columns, range_columns)
                    .map(|score| (key, score, &entry.version))
            })
            .max_by(|(_, score_a, version_a), (_, score_b, version_b)| {
                score_a.cmp(score_b).then_with(|| version_a.cmp(version_b))
            })
            .map(|(k, score, _)| (k, score));

        match routed_key {
            Some((routed_key, needs_filtering)) => {
                let routed_entry = entries.get(routed_key).expect("routed key must exist");
                if routed_key != key {
                    debug!("routing index request from {key} to {routed_key}");
                }
                BestIndexState::Serving(BestIndex {
                    key: routed_key.clone(),
                    index: routed_entry.index.clone(),
                    primary_key_columns: routed_entry.primary_key_columns.clone(),
                    data: routed_entry.data.clone(),
                    needs_filtering: needs_filtering.clone(),
                })
            }
            None => {
                let has_serving = candidates
                    .iter()
                    .filter_map(|key| entries.get(key))
                    .any(|entry| entry.status == IndexStatus::Serving);
                if has_serving {
                    BestIndexState::NoMatchingIndex
                } else {
                    BestIndexState::NotServing(requested_entry.progress)
                }
            }
        }
    }

    pub(crate) fn best_index(
        &self,
        key: &IndexKey,
        equality_columns: &[ColumnName],
        range_columns: &[ColumnName],
        routing: bool,
    ) -> BestIndexState<VsIndexSearch, VsIndexData> {
        self.best_index_in(
            &self.vs_entries,
            key,
            equality_columns,
            range_columns,
            routing,
        )
    }

    pub(crate) fn best_fts_index(
        &self,
        key: &IndexKey,
        equality_columns: &[ColumnName],
        range_columns: &[ColumnName],
        routing: bool,
    ) -> BestIndexState<FtsIndex, FtsIndexData> {
        self.best_index_in(
            &self.fts_entries,
            key,
            equality_columns,
            range_columns,
            routing,
        )
    }

    pub(crate) fn best_pattern_index(
        &self,
        key: &IndexKey,
        equality_columns: &[ColumnName],
        range_columns: &[ColumnName],
        routing: bool,
    ) -> BestIndexState<PatternIndex, PatternIndexData> {
        self.best_index_in(
            &self.pattern_entries,
            key,
            equality_columns,
            range_columns,
            routing,
        )
    }
}
