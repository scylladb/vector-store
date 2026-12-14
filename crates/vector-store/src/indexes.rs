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
/// (i.e., indexes over the same keyspace, table, and target column).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct RoutingGroupKey {
    keyspace: KeyspaceName,
    table: TableName,
    columns: NonemptyArc<ColumnName>,
}

impl From<&IndexMetadata> for RoutingGroupKey {
    fn from(metadata: &IndexMetadata) -> Self {
        Self {
            keyspace: metadata.keyspace_name.clone(),
            table: metadata.table_name.clone(),
            columns: metadata.target_columns.clone(),
        }
    }
}

/// The restrictions of a full-text or pattern query, as routing sees them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TextRestrictions {
    /// The query restricts nothing.
    None,
    /// Every restriction is a single-column `==` on one of these columns.
    Equality(Vec<ColumnName>),
    /// The query holds a restriction of another kind.
    Other,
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

#[derive(Debug)]
pub(crate) struct VsIndexData {
    filtering_columns: NonemptyArc<ColumnName>,
    table_columns: Arc<HashMap<ColumnName, NativeType>>,
    options: crate::IndexOptionsVs,
}

#[derive(Debug)]
pub(crate) struct FtsIndexData {
    options: crate::IndexOptionsFts,
}

#[derive(Debug)]
pub(crate) struct PatternIndexData {
    options: crate::IndexOptionsPattern,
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
        if !equality_columns
            .iter()
            .chain(range_columns.iter())
            .all(|col| self.data.filtering_columns.contains(col))
        {
            return None;
        }

        match &self.partitioning {
            DbIndexPartitioning::Global => {
                let uncovered = equality_columns.len() + range_columns.len();
                Some(if uncovered == 0 {
                    NeedsFiltering::No
                } else {
                    NeedsFiltering::Yes(uncovered)
                })
            }
            DbIndexPartitioning::Local(pk_columns) => {
                if !pk_columns.iter().all(|col| equality_columns.contains(col)) {
                    return None;
                }
                let uncovered =
                    equality_columns.len() - pk_columns.len().get() + range_columns.len();
                Some(if uncovered == 0 {
                    NeedsFiltering::No
                } else {
                    NeedsFiltering::Yes(uncovered)
                })
            }
        }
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

    /// A global index serves only a query without restrictions. A local one
    /// serves only a query that restricts exactly its partition key columns,
    /// each with `==`.
    fn serves(&self, restrictions: &TextRestrictions) -> bool {
        match (&self.partitioning, restrictions) {
            (DbIndexPartitioning::Global, TextRestrictions::None) => true,
            (DbIndexPartitioning::Local(pk_columns), TextRestrictions::Equality(columns)) => {
                columns.len() == pk_columns.len().get()
                    && pk_columns.iter().all(|col| columns.contains(col))
            }
            _ => false,
        }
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

    /// Only a global index serves a query, and only one without restrictions.
    fn serves(&self, restrictions: &TextRestrictions) -> bool {
        matches!(
            (&self.partitioning, restrictions),
            (DbIndexPartitioning::Global, TextRestrictions::None)
        )
    }
}

/// Result of routing a query to the best matching index of its kind.
pub(crate) enum BestIndexState<T> {
    /// The requested index does not exist at all.
    NotFound,
    /// The requested index exists but no serving candidate was found.
    NotServing(Progress),
    /// Serving candidates exist but none can handle a query with the given restrictions
    NoMatchingIndex,
    /// A serving candidate was found.
    Serving(T),
}

impl<T> BestIndexState<T> {
    fn map<U>(self, f: impl FnOnce(T) -> U) -> BestIndexState<U> {
        match self {
            BestIndexState::NotFound => BestIndexState::NotFound,
            BestIndexState::NotServing(progress) => BestIndexState::NotServing(progress),
            BestIndexState::NoMatchingIndex => BestIndexState::NoMatchingIndex,
            BestIndexState::Serving(serving) => BestIndexState::Serving(f(serving)),
        }
    }
}

pub(crate) struct BestVsIndex {
    pub(crate) key: IndexKey,
    pub(crate) index: mpsc::Sender<VsIndexSearch>,
    pub(crate) primary_key_columns: NonemptyArc<ColumnName>,
    pub(crate) filtering_columns: NonemptyArc<ColumnName>,
    pub(crate) table_columns: Arc<HashMap<ColumnName, NativeType>>,
    pub(crate) needs_filtering: NeedsFiltering,
}

pub(crate) struct BestTextIndex<I> {
    pub(crate) key: IndexKey,
    pub(crate) index: mpsc::Sender<I>,
    pub(crate) primary_key_columns: NonemptyArc<ColumnName>,
}

impl<I> BestTextIndex<I> {
    fn new<D>(key: &IndexKey, entry: &IndexEntry<I, D>) -> Self {
        Self {
            key: key.clone(),
            index: entry.index.clone(),
            primary_key_columns: entry.primary_key_columns.clone(),
        }
    }
}

/// An index present in the schema that Vector Store skipped at discovery.
#[derive(Debug)]
pub(crate) struct UnsupportedIndexEntry {
    pub(crate) kind: IndexKind,
    pub(crate) reason: String,
}

/// Indexes of one kind and a map of routing group to the keys of the indexes that belong to it.
///
/// Each kind has its own groups, so a query is never routed to an index of another kind
/// on the same column.
struct IndexGroups<I, D> {
    entries: HashMap<IndexKey, IndexEntry<I, D>>,
    routing: HashMap<RoutingGroupKey, Vec<IndexKey>>,
}

impl<I, D: std::fmt::Debug> std::fmt::Debug for IndexGroups<I, D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexGroups")
            .field("entries", &self.entries)
            .field("routing", &self.routing)
            .finish()
    }
}

impl<I, D> IndexGroups<I, D> {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            routing: HashMap::new(),
        }
    }

    fn insert(&mut self, key: IndexKey, entry: IndexEntry<I, D>) {
        let routing_group = entry.routing_group.clone();
        self.entries.insert(key.clone(), entry);
        self.routing.entry(routing_group).or_default().push(key);
    }

    fn remove(&mut self, key: &IndexKey) -> bool {
        let Some(entry) = self.entries.remove(key) else {
            return false;
        };
        if let Entry::Occupied(mut e) = self.routing.entry(entry.routing_group) {
            e.get_mut().retain(|k| k != key);
            if e.get().is_empty() {
                e.remove();
            }
        }
        true
    }

    /// Determines the index to route a query to, given a requested `IndexKey`.
    ///
    /// When `routing` is `true`, ensures queries are routed to the most
    /// up-to-date and best-matching index by applying the following logic:
    ///
    /// 1. Returns `NotFound` if the requested index key does not exist.
    /// 2. Identifies all candidate indexes within the same routing group
    ///    (i.e., sharing the same keyspace, table, and target column).
    /// 3. Filters out candidates for which `score` returns `None` (invalid).
    /// 4. Narrows down the remaining candidates to those that are actively serving.
    /// 5. Picks the candidate with the highest score, breaking ties by
    ///    the newest `IndexVersion`.
    /// 6. Returns `NotServing` if no candidate meets the criteria.
    ///
    /// When `routing` is `false`, the only candidate considered is the
    /// requested index itself - the query is served by exactly the named
    /// index, or not at all.
    fn best<'a, S: Ord>(
        &'a self,
        key: &'a IndexKey,
        routing: bool,
        score: impl Fn(&IndexEntry<I, D>) -> Option<S>,
    ) -> BestIndexState<(&'a IndexKey, &'a IndexEntry<I, D>, S)> {
        let Some(requested_entry) = self.entries.get(key) else {
            return BestIndexState::NotFound;
        };
        let candidates: &[IndexKey] = if routing {
            self.routing
                .get(&requested_entry.routing_group)
                .expect("routing must contain group for every index in entries")
        } else {
            std::slice::from_ref(key)
        };

        let routed = candidates
            .iter()
            .filter_map(|key| self.entries.get(key).map(|entry| (key, entry)))
            .filter(|(_, entry)| entry.status == IndexStatus::Serving)
            .filter_map(|(key, entry)| score(entry).map(|score| (key, entry, score)))
            .max_by(|(_, entry_a, score_a), (_, entry_b, score_b)| {
                score_a
                    .cmp(score_b)
                    .then_with(|| entry_a.version.cmp(&entry_b.version))
            });

        match routed {
            Some(routed) => {
                if routed.0 != key {
                    debug!("routing index request from {key} to {}", routed.0);
                }
                BestIndexState::Serving(routed)
            }
            None => {
                let has_serving = candidates
                    .iter()
                    .filter_map(|key| self.entries.get(key))
                    .any(|entry| entry.status == IndexStatus::Serving);
                if has_serving {
                    BestIndexState::NoMatchingIndex
                } else {
                    BestIndexState::NotServing(requested_entry.progress)
                }
            }
        }
    }
}

/// Storage for all active indexes.
#[derive(Debug)]
pub(crate) struct Indexes {
    vs: IndexGroups<VsIndexSearch, VsIndexData>,
    fts: IndexGroups<FtsIndex, FtsIndexData>,
    pattern: IndexGroups<PatternIndex, PatternIndexData>,
    unsupported: HashMap<IndexKey, UnsupportedIndexEntry>,
}

impl Indexes {
    pub(crate) fn new() -> Self {
        Self {
            vs: IndexGroups::new(),
            fts: IndexGroups::new(),
            pattern: IndexGroups::new(),
            unsupported: HashMap::new(),
        }
    }

    pub(crate) fn get_vs(&self, key: &IndexKey) -> Option<&VsIndexEntry> {
        self.vs.entries.get(key)
    }

    pub(crate) fn get_vs_mut(&mut self, key: &IndexKey) -> Option<&mut VsIndexEntry> {
        self.vs.entries.get_mut(key)
    }

    pub(crate) fn get_fts(&self, key: &IndexKey) -> Option<&FtsIndexEntry> {
        self.fts.entries.get(key)
    }

    pub(crate) fn get_fts_mut(&mut self, key: &IndexKey) -> Option<&mut FtsIndexEntry> {
        self.fts.entries.get_mut(key)
    }

    pub(crate) fn get_pattern(&self, key: &IndexKey) -> Option<&PatternIndexEntry> {
        self.pattern.entries.get(key)
    }

    pub(crate) fn get_pattern_mut(&mut self, key: &IndexKey) -> Option<&mut PatternIndexEntry> {
        self.pattern.entries.get_mut(key)
    }

    pub(crate) fn contains_key(&self, key: &IndexKey) -> bool {
        self.vs.entries.contains_key(key)
            || self.fts.entries.contains_key(key)
            || self.pattern.entries.contains_key(key)
    }

    pub(crate) fn insert_vs(&mut self, key: IndexKey, entry: VsIndexEntry) {
        self.vs.insert(key, entry);
    }

    pub(crate) fn insert_fts(&mut self, key: IndexKey, entry: FtsIndexEntry) {
        self.fts.insert(key, entry);
    }

    pub(crate) fn insert_pattern(&mut self, key: IndexKey, entry: PatternIndexEntry) {
        self.pattern.insert(key, entry);
    }

    pub(crate) fn remove(&mut self, key: &IndexKey) -> bool {
        self.vs.remove(key) || self.fts.remove(key) || self.pattern.remove(key)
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
        self.vs.entries.iter()
    }

    pub(crate) fn iter_fts(&self) -> impl Iterator<Item = (&IndexKey, &FtsIndexEntry)> {
        self.fts.entries.iter()
    }

    pub(crate) fn iter_pattern(&self) -> impl Iterator<Item = (&IndexKey, &PatternIndexEntry)> {
        self.pattern.entries.iter()
    }

    pub(crate) fn iter_unsupported(
        &self,
    ) -> impl Iterator<Item = (&IndexKey, &UnsupportedIndexEntry)> {
        self.unsupported.iter()
    }

    pub(crate) fn best_index(
        &self,
        key: &IndexKey,
        equality_columns: &[ColumnName],
        range_columns: &[ColumnName],
        routing: bool,
    ) -> BestIndexState<BestVsIndex> {
        self.vs
            .best(key, routing, |entry| {
                entry.score_index(equality_columns, range_columns)
            })
            .map(|(key, entry, needs_filtering)| BestVsIndex {
                key: key.clone(),
                index: entry.index.clone(),
                primary_key_columns: entry.primary_key_columns.clone(),
                filtering_columns: entry.data.filtering_columns.clone(),
                table_columns: Arc::clone(&entry.data.table_columns),
                needs_filtering,
            })
    }

    pub(crate) fn best_fts_index(
        &self,
        key: &IndexKey,
        restrictions: &TextRestrictions,
        routing: bool,
    ) -> BestIndexState<BestTextIndex<FtsIndex>> {
        self.fts
            .best(key, routing, |entry| {
                entry.serves(restrictions).then_some(())
            })
            .map(|(key, entry, ())| BestTextIndex::new(key, entry))
    }

    pub(crate) fn best_pattern_index(
        &self,
        key: &IndexKey,
        restrictions: &TextRestrictions,
        routing: bool,
    ) -> BestIndexState<BestTextIndex<PatternIndex>> {
        self.pattern
            .best(key, routing, |entry| {
                entry.serves(restrictions).then_some(())
            })
            .map(|(key, entry, ())| BestTextIndex::new(key, entry))
    }
}
