/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

mod chunk_timestamps;
mod column;
mod column_vec;
mod column_vec_chunks;
mod partition_id;
mod primary_id;
mod vec_chunks;

use crate::ColumnName;
use crate::DbIndexedValue;
use crate::IndexKey;
use crate::NonemptyArc;
use crate::NonemptyBox;
use crate::PartitionKey;
use crate::PrimaryKey;
use crate::Restriction;
use crate::Timestamp;
use crate::Vector;
use crate::cql_types;
use crate::primary_key::normalize;
use crate::table::chunk_timestamps::ChunkTimestampsExclusive;
use crate::timestamp::Timestamped;
use anyhow::anyhow;
use anyhow::bail;
use chunk_timestamps::ChunkTimestamps;
use column::Column;
use column_vec::ColumnVec;
use column_vec_chunks::ColumnVecChunks;
use itertools::Itertools;
pub(crate) use partition_id::IndexId;
pub(crate) use partition_id::IndexIdGenerator;
pub use partition_id::PartitionId;
use primary_id::Epoch;
pub use primary_id::PrimaryId;
use scylla::cluster::metadata::NativeType;
use scylla::value::CqlValue;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::collections::btree_map::Entry;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tap::Pipe;
use tracing::debug;
use vec_chunks::Chunk;
use vec_chunks::VecChunks;

/// Idx is a trait for types that can be used as an index in the column vectors.
trait Idx {
    fn idx(&self) -> usize;
}

/// A newtype for partition size
#[derive(Clone, Copy, Debug, derive_more::From, derive_more::Into, derive_more::AsRef)]
struct PartitionSize(usize);

/// A struct that stores free PrimaryIds. It is used to efficiently use ids of preallocated or
/// deleted rows.
#[derive(Debug)]
struct FreePrimaryIds(VecDeque<PrimaryId>);

impl FreePrimaryIds {
    fn take_id(&mut self) -> anyhow::Result<PrimaryId> {
        self.0
            .pop_front()
            .ok_or(anyhow!("Primary ids should be reserved"))
    }
}

/// A struct that stores free PartitionIds. It is used to efficiently use ids of preallocated or
/// deleted rows.
#[derive(Debug)]
struct FreePartitionIds(VecDeque<PartitionId>);

impl FreePartitionIds {
    fn take_id(&mut self) -> anyhow::Result<PartitionId> {
        self.0
            .pop_front()
            .ok_or(anyhow!("Partition ids should be reserved"))
    }

    fn return_id(&mut self, id: PartitionId) {
        self.0.push_back(id);
    }
}

/// An enum that represents the data of an index specific to the index type.
#[derive(Debug)]
enum IndexData {
    Global,
    Local {
        /// Column names for which the index is built. The order of column names is important, as it
        /// defines the order of values in the index key.
        partition_key_columns: NonemptyArc<ColumnName>,

        nonpk_partition_key_columns: Box<[ColumnName]>,

        map: BTreeMap<PartitionKey, PartitionId>,
        free_ids: FreePartitionIds,
        keys: ColumnVec<PartitionId, Option<PartitionKey>>,
        ids: ColumnVec<PrimaryId, Option<PartitionId>>,

        sizes: ColumnVec<PartitionId, PartitionSize>,
    },
}

impl IndexData {
    /// Returns true if partition is empty
    fn remove_row_from_partition(
        &mut self,
        primary_id: PrimaryId,
        partition_id: PartitionId,
    ) -> bool {
        match self {
            Self::Global { .. } => false,
            Self::Local {
                keys,
                sizes,
                map,
                ids,
                free_ids,
                ..
            } => {
                if let Some(stored_partition_id) = ids.get_mut(primary_id) {
                    *stored_partition_id = None;
                }
                let is_empty = sizes
                    .get_mut(partition_id)
                    .map(|size| {
                        if size.0 > 0 {
                            size.0 -= 1;
                        } else {
                            debug!(
                                "Partition size should be greater than 0 when removing a row, \
                                but got {size:?} for partition_id {partition_id:?}"
                            );
                            debug_assert!(false);
                        }
                        size.0 == 0
                    })
                    .unwrap_or(false);
                if is_empty && let Some(key) = keys.get_mut(partition_id).and_then(|key| key.take())
                {
                    map.remove(&key);
                    free_ids.return_id(partition_id);
                }
                is_empty
            }
        }
    }

    fn insert_row_into_partition(&mut self, primary_id: PrimaryId, partition_id: PartitionId) {
        match self {
            Self::Global { .. } => {}
            Self::Local { ids, sizes, .. } => {
                if let Some(partition_id_storage) = ids.get_mut(primary_id) {
                    partition_id_storage.replace(partition_id);
                }

                if let Some(size) = sizes.get_mut(partition_id) {
                    size.0 += 1;
                }
            }
        }
    }

    fn get_partition_key(
        &self,
        index_id: IndexId,
        primary_id: PrimaryId,
        primary_keys: &ColumnVec<PrimaryId, Option<PrimaryKey>>,
        columns: &BTreeMap<ColumnName, Column>,
    ) -> anyhow::Result<ProcessingPartition> {
        match &self {
            IndexData::Global => Ok(ProcessingPartition::Existing(PartitionId::global(index_id))),

            IndexData::Local {
                map,
                ids,
                partition_key_columns,
                nonpk_partition_key_columns,
                ..
            } => {
                let partition_id_ids = *ids
                    .get(primary_id)
                    .ok_or_else(|| anyhow!("PrimaryId index out of partition ids bounds"))?;

                if nonpk_partition_key_columns.is_empty()
                    && let Some(partition_id) = partition_id_ids
                {
                    return Ok(ProcessingPartition::Existing(partition_id));
                }
                let Some(partition_key) = partition_key(
                    primary_id,
                    partition_key_columns.as_slice(),
                    primary_keys,
                    columns,
                ) else {
                    if let Some(partition_id) = partition_id_ids {
                        return Ok(ProcessingPartition::MissingKey(partition_id));
                    } else {
                        return Ok(ProcessingPartition::Missing);
                    }
                };

                let Some(&partition_id_map) = map.get(&partition_key) else {
                    if let Some(partition_id) = partition_id_ids {
                        return Ok(ProcessingPartition::MoveToNew(partition_id, partition_key));
                    } else {
                        return Ok(ProcessingPartition::New(partition_key));
                    }
                };
                let Some(partition_id_ids) = partition_id_ids else {
                    return Ok(ProcessingPartition::AddToExisting(partition_id_map));
                };
                if partition_id_map == partition_id_ids {
                    Ok(ProcessingPartition::Existing(partition_id_ids))
                } else {
                    Ok(ProcessingPartition::MoveToExisting {
                        cur: partition_id_ids,
                        new: partition_id_map,
                    })
                }
            }
        }
    }

    fn create_partition(&mut self, partition_key: PartitionKey) -> anyhow::Result<PartitionId> {
        match self {
            IndexData::Global => {
                bail!("Global index does not support partition keys")
            }

            IndexData::Local {
                map,
                free_ids,
                keys,
                sizes,
                ..
            } => {
                let partition_id = match map.entry(partition_key.clone()) {
                    Entry::Occupied(entry) => {
                        debug!(
                            "Partition key {partition_key:?} already exists in map \
                            with partition_id {:?} while trying to create a new partition",
                            entry.get()
                        );
                        debug_assert!(false);
                        *entry.get()
                    }

                    Entry::Vacant(entry) => {
                        let partition_id = free_ids.take_id()?;
                        entry.insert(partition_id);
                        keys.get_mut(partition_id)
                            .ok_or_else(|| {
                                anyhow!("PartitionId index out of partition keys bounds")
                            })?
                            .replace(partition_key);
                        partition_id
                    }
                };
                if let Some(size) = sizes.get_mut(partition_id) {
                    if size.0 > 0 {
                        debug!(
                            "Partition size should be 0 when creating a new partition, \
                            but got {size:?} for partition_id {partition_id:?}"
                        );
                        debug_assert!(false);
                    }
                    size.0 = 0;
                }
                Ok(partition_id)
            }
        }
    }
}

/// A struct that represents an index in the table.
#[derive(Debug)]
struct Index {
    index_id: IndexId,

    data: IndexData,

    /// The columns this index indexes - for a vector index, the single
    /// column holding the vector. Unlike the filtering columns below, no
    /// value for them is stored in the table: a target column's value lives
    /// in the index itself, which can reconstruct it when an ANN request
    /// asks for that column.
    target_columns: NonemptyArc<ColumnName>,

    filtering_columns: Arc<[ColumnName]>,

    /// Timestamps of the last vector update
    values_timestamps: ColumnVecChunks<PrimaryId, ChunkTimestamps>,
}

#[derive(Debug)]
enum ProcessingPartition {
    Existing(PartitionId),
    New(PartitionKey),
    AddToExisting(PartitionId),
    MoveToNew(PartitionId, PartitionKey),
    MoveToExisting { cur: PartitionId, new: PartitionId },
    MissingKey(PartitionId),
    Missing,
}

impl ProcessingPartition {
    fn is_changing_partitions(&self) -> bool {
        matches!(
            self,
            Self::MoveToNew(_, _)
                | Self::MoveToExisting { .. }
                | Self::MissingKey(_)
                | Self::New(_)
        )
    }
}

impl Index {
    const INCREMENT_SIZE: usize = 1 << 8;

    fn new_global(
        index_id: IndexId,
        target_columns: NonemptyArc<ColumnName>,
        filtering_columns: Arc<[ColumnName]>,
    ) -> Self {
        Self {
            index_id,
            data: IndexData::Global,
            values_timestamps: ColumnVecChunks::new(ChunkTimestamps::new(target_columns.len())),
            target_columns,
            filtering_columns,
        }
    }

    fn new_local(
        index_id: IndexId,
        primary_key_columns: &[ColumnName],
        partition_key_columns: NonemptyArc<ColumnName>,
        target_columns: NonemptyArc<ColumnName>,
        filtering_columns: Arc<[ColumnName]>,
    ) -> Self {
        Self {
            index_id,
            values_timestamps: ColumnVecChunks::new(ChunkTimestamps::new(target_columns.len())),
            target_columns,
            filtering_columns,
            data: IndexData::Local {
                nonpk_partition_key_columns: partition_key_columns
                    .iter()
                    .filter(|col| !primary_key_columns.contains(col))
                    .cloned()
                    .collect(),
                partition_key_columns,
                map: BTreeMap::new(),
                free_ids: FreePartitionIds(VecDeque::new()),
                keys: ColumnVec::new(),
                ids: ColumnVec::new(),
                sizes: ColumnVec::new(),
            },
        }
    }

    fn resize_primary_ids_with(&mut self, new_size: usize) {
        match &mut self.data {
            IndexData::Global => {}
            IndexData::Local { ids, .. } => ids.resize_with(new_size, || None),
        }
        self.values_timestamps.resize(new_size);
    }

    fn resize_partition_ids(&mut self) -> anyhow::Result<()> {
        let IndexData::Local {
            map,
            free_ids,
            keys,
            sizes,
            ..
        } = &mut self.data
        else {
            return Ok(());
        };
        if !free_ids.0.is_empty() {
            return Ok(());
        }
        let start = map.len();
        let end = start + Self::INCREMENT_SIZE;
        free_ids.0.reserve(Self::INCREMENT_SIZE);
        (start..end)
            .map(|id| PartitionId::try_new(id, self.index_id))
            .try_for_each(|id| {
                id.map(|id| {
                    free_ids.0.push_back(id);
                })
            })?;
        keys.resize_with(end, || None);
        sizes.resize_with(end, || PartitionSize(0));
        Ok(())
    }

    fn nonpk_partition_key_columns(&self) -> impl Iterator<Item = &ColumnName> {
        let partition_key_columsn = match &self.data {
            IndexData::Global => None,
            IndexData::Local {
                nonpk_partition_key_columns,
                ..
            } => Some(nonpk_partition_key_columns.iter()),
        };
        partition_key_columsn.into_iter().flatten()
    }
}

fn partition_key(
    primary_id: PrimaryId,
    partition_key_columns: &[ColumnName],
    primary_keys: &ColumnVec<PrimaryId, Option<PrimaryKey>>,
    columns: &BTreeMap<ColumnName, Column>,
) -> Option<PartitionKey> {
    partition_key_columns
        .iter()
        .map(|name| columns.get(name))
        .map(|column| column.and_then(|column| column.get(primary_id, primary_keys)))
        .collect()
}

/// A struct that represents a table in the database.
#[derive(Debug)]
pub struct Table {
    partition_primary_key_count: NonZeroUsize,
    needs_ck_normalization: bool,
    primary_ids: BTreeMap<PrimaryKey, PrimaryId>,
    free_primary_ids: FreePrimaryIds,
    primary_keys: ColumnVec<PrimaryId, Option<PrimaryKey>>,

    columns: BTreeMap<ColumnName, Column>,

    _index_id_generator: IndexIdGenerator,
    index_ids: BTreeMap<IndexKey, IndexId>,
    indexes: BTreeMap<IndexId, Index>,
}

impl Table {
    const INCREMENT_SIZE: usize = 1 << 10;

    pub(crate) fn new(
        index_key: IndexKey,
        primary_key_columns: NonemptyArc<ColumnName>,
        partition_primary_key_count: NonZeroUsize,
        partition_key_columns: Option<NonemptyArc<ColumnName>>,
        target_columns: NonemptyArc<ColumnName>,
        filtering_columns: Arc<[ColumnName]>,
        table_columns: Arc<HashMap<ColumnName, NativeType>>,
    ) -> anyhow::Result<Self> {
        if partition_primary_key_count > primary_key_columns.len() {
            bail!(
                "Partition key count ({partition_primary_key_count}) \
                cannot be greater than primary key columns \
                count ({primary_count}) for index {index_key:?}",
                primary_count = primary_key_columns.len(),
            );
        }
        let mut index_id_generator = IndexIdGenerator::new();
        let mut indexes = BTreeMap::new();
        let mut index_ids = BTreeMap::new();
        let index_id = index_id_generator.next(partition_key_columns.is_none())?;
        let index = if let Some(partition_key_columns) = partition_key_columns.as_ref() {
            Index::new_local(
                index_id,
                primary_key_columns.as_slice(),
                partition_key_columns.clone(),
                target_columns,
                Arc::clone(&filtering_columns),
            )
        } else {
            Index::new_global(index_id, target_columns, Arc::clone(&filtering_columns))
        };
        indexes.insert(index_id, index);
        index_ids.insert(index_key, index_id);
        let mut columns = primary_key_columns
            .iter()
            .enumerate()
            .map(|(idx, name)| (name.clone(), Column::PrimaryKey(idx.into())))
            .collect::<BTreeMap<_, _>>();
        let column_with_values = partition_key_columns
            .as_ref()
            .map(|vec| vec.as_slice())
            .unwrap_or(&[])
            .iter()
            .chain(filtering_columns.iter())
            .filter(|name| !columns.contains_key(*name))
            .map(|name| {
                table_columns
                    .get(name)
                    .ok_or_else(|| anyhow::anyhow!("Column {name} not found in table columns"))
                    .and_then(Column::new)
                    .map(|column| (name.clone(), column))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        columns.extend(column_with_values);
        let needs_ck_normalization = primary_key_columns.as_slice()
            [partition_primary_key_count.get()..]
            .iter()
            .any(|col| matches!(table_columns.get(col), Some(NativeType::Decimal)));
        let mut table = Self {
            primary_ids: BTreeMap::new(),
            free_primary_ids: FreePrimaryIds(VecDeque::new()),
            primary_keys: ColumnVec::new(),
            partition_primary_key_count,
            needs_ck_normalization,
            columns,
            _index_id_generator: index_id_generator,
            index_ids,
            indexes,
        };
        table.reserve_primary_ids()?;
        table.reserve_partition_ids()?;
        Ok(table)
    }

    /// Normalize clustering key columns of a primary key for BTreeMap lookups.
    /// Partition key columns are kept as-is; clustering key Decimals are normalized
    /// so that semantically equal values (e.g. 1.0 vs 1.00) produce identical keys.
    ///
    /// The original (unnormalized) primary key is stored in `primary_keys` ColumnVec
    /// and returned in ANN responses. The exact CK representation depends on CDC
    /// delivery order — similarly to Scylla itself, which does not guarantee a
    /// specific representation after concurrent writes or repair.
    fn normalize_primary_key(&self, key: &PrimaryKey) -> PrimaryKey {
        if !self.needs_ck_normalization {
            return key.clone();
        }
        let normalized: PrimaryKey = (0..key.len())
            .map(|idx| {
                let value = key.get(idx).expect("primary key column exists");
                if idx >= self.partition_primary_key_count.get() {
                    normalize(value)
                } else {
                    value
                }
            })
            .collect();
        if normalized == *key {
            key.clone()
        } else {
            normalized
        }
    }

    fn reserve_primary_ids(&mut self) -> anyhow::Result<()> {
        if !self.free_primary_ids.0.is_empty() {
            return Ok(());
        }
        let start = self.primary_ids.len();
        let end = start + Self::INCREMENT_SIZE;
        self.free_primary_ids.0.reserve(Self::INCREMENT_SIZE);
        (start..end)
            .map(|idx| PrimaryId::try_new(idx, Epoch::new()))
            .take_while(|id| id.is_ok())
            .for_each(|id| {
                self.free_primary_ids.0.push_back(id.unwrap());
            });
        if self.free_primary_ids.0.is_empty() {
            bail!("Failed to reserve vector ids: no more ids available");
        }
        let new_size = start + self.free_primary_ids.0.len();

        self.primary_keys.resize_with(new_size, || None);
        self.columns
            .iter_mut()
            .for_each(|(_, column)| column.resize_with(new_size));
        self.indexes
            .iter_mut()
            .for_each(|(_, index)| index.resize_primary_ids_with(new_size));
        Ok(())
    }

    fn reserve_partition_ids(&mut self) -> anyhow::Result<()> {
        self.indexes
            .iter_mut()
            .try_for_each(|(_, index)| index.resize_partition_ids())?;
        Ok(())
    }

    fn is_valid_primary_id(&self, partition_id: PartitionId, primary_id: PrimaryId) -> bool {
        self.indexes
            .get(&partition_id.index_id())
            .and_then(|index| index.values_timestamps.get(primary_id).map(|v| v.epoch()))
            .is_some_and(|epoch| epoch == primary_id.epoch())
    }

    fn add_primary_key(&mut self, primary_key: &PrimaryKey) -> anyhow::Result<PrimaryId> {
        let normalized_key = self.normalize_primary_key(primary_key);

        match self.primary_ids.entry(normalized_key) {
            Entry::Occupied(entry) => Ok(*entry.get()),
            Entry::Vacant(entry) => {
                let primary_id = self.free_primary_ids.take_id()?;
                entry.insert(primary_id);
                self.primary_keys
                    .get_mut(primary_id)
                    .ok_or_else(|| anyhow!("PrimaryId index out of primary keys bounds"))?
                    .replace(primary_key.clone());
                Ok(primary_id)
            }
        }
    }
}

#[derive(Debug)]
struct CompareTimestamps {
    is_cur_tombstone: bool,
    is_new_tombstone: bool,
    is_newer_timestamp: bool,
    is_same_timestamp: bool,
}

fn compare_timestamps(
    values_timestamps: &ChunkTimestampsExclusive,
    timestamps: &[Timestamped<()>],
) -> anyhow::Result<CompareTimestamps> {
    timestamps
        .iter()
        .enumerate()
        .map(|(idx, new)| {
            values_timestamps
                .timestamp(idx)
                .ok_or_else(|| anyhow!("Failed to compare timestamp:  missing timestamped({idx})"))
                .map(|cur| (cur, new))
        })
        .fold_ok(
            CompareTimestamps {
                is_cur_tombstone: false,
                is_new_tombstone: true,
                is_newer_timestamp: false,
                is_same_timestamp: true,
            },
            |mut comparision, (cur, new)| {
                if cur.is_tombstone() {
                    comparision.is_cur_tombstone = true;
                }
                if new.is_valid() {
                    comparision.is_new_tombstone = false;
                }
                if cur.timestamp() < new.timestamp() {
                    comparision.is_newer_timestamp = true;
                }
                if cur.timestamp() != new.timestamp() {
                    comparision.is_same_timestamp = false;
                }
                comparision
            },
        )
}

fn update_timestamps(
    mut values_timestamps: ChunkTimestampsExclusive,
    timestamps: NonemptyBox<Timestamped<()>>,
) -> anyhow::Result<()> {
    timestamps
        .into_iter()
        .enumerate()
        .try_for_each(|(idx, timestamped)| {
            values_timestamps
                .set_timestamp(idx, timestamped)
                .ok_or_else(|| anyhow!("Failed to update timestamp: missing timestamped({idx})"))
        })
}

fn update_columns<'a>(
    primary_id: PrimaryId,
    columns: &mut BTreeMap<ColumnName, Column>,
    column_names: impl IntoIterator<Item = &'a ColumnName>,
    values: Box<[(Timestamp, Option<CqlValue>)]>,
) -> anyhow::Result<()> {
    values
        .into_iter()
        .zip(column_names)
        .try_for_each(|((timestamp, value), column_name)| {
            let column = columns
                .get_mut(column_name)
                .ok_or_else(|| anyhow!("Column {column_name} not found in table columns"))?;
            if let Some(value) = value {
                column.insert(primary_id, timestamp, value)
            } else {
                column.remove(primary_id, timestamp)
            }
        })
}

#[derive(Debug, PartialEq)]
enum SplittingValues {
    Vector(Vector),
    Document(String),
}

struct SplitValuesFiltering {
    values: Option<SplittingValues>,
    timestamps: NonemptyBox<Timestamped<()>>,
    filtering: Box<[(Timestamp, Option<CqlValue>)]>,
}

fn split_values_filtering(
    values: NonemptyBox<Timestamped<DbIndexedValue>>,
) -> anyhow::Result<SplitValuesFiltering> {
    let mut row_values = values.into_iter();

    let (values, timestamps) = {
        let Some(value) = row_values.next() else {
            bail!("Expected vector or document value for first column, got None");
        };

        let timestamp = value.timestamp();
        let timestamped = if value.is_valid() {
            Timestamped::new_valid(timestamp)
        } else {
            Timestamped::new_tombstone(timestamp)
        };
        let timestamps = NonemptyBox::new([timestamped]).unwrap();

        let values = value.into_value().map(|value| Ok(match value {
            DbIndexedValue::Vector(vector) => SplittingValues::Vector(vector),
            DbIndexedValue::Document(document) => SplittingValues::Document(document),
            DbIndexedValue::Filtering(_) => {
                bail!("Expected vector or document value for first column, got filtering value")
            }
        })).transpose()?;
        (values, timestamps)
    };

    let filtering = row_values
        .map(|value| (value.timestamp(), value.into_value()))
        .map(|(timestamp, value)| {
            let filtering_value = match value {
                Some(DbIndexedValue::Filtering(filtering_value)) => Some(filtering_value),
                Some(DbIndexedValue::Vector(_)) | Some(DbIndexedValue::Document(_)) => {
                    bail!("Expected filtering value for column, got vector or document value");
                }
                None => None,
            };
            Ok((timestamp, filtering_value))
        })
        .collect::<Result<Box<_>, _>>()?;

    Ok(SplitValuesFiltering {
        values,
        timestamps,
        filtering,
    })
}

#[derive(Debug)]
enum UpdateWork {
    None,
    MoveInsidePartition(PartitionId),
    MoveBetweenPartitions { cur: PartitionId, new: PartitionId },
    AddToPartition(PartitionId),
    RemoveFromPartition(PartitionId),
}

impl UpdateWork {
    fn new(
        processing_partition: ProcessingPartition,
        compare_timestamps: CompareTimestamps,
        index_data: &mut IndexData,
        values: &mut Option<SplittingValues>,
        timestamps: &mut NonemptyBox<Timestamped<()>>,
    ) -> anyhow::Result<Option<Self>> {
        let CompareTimestamps {
            is_cur_tombstone,
            is_new_tombstone,
            ..
        } = compare_timestamps;
        let work = match processing_partition {
            ProcessingPartition::Existing(partition_id) => {
                if is_cur_tombstone {
                    if is_new_tombstone {
                        UpdateWork::None
                    } else {
                        UpdateWork::AddToPartition(partition_id)
                    }
                } else {
                    if is_new_tombstone {
                        UpdateWork::RemoveFromPartition(partition_id)
                    } else {
                        UpdateWork::MoveInsidePartition(partition_id)
                    }
                }
            }

            ProcessingPartition::New(partition_key) => {
                if is_new_tombstone {
                    UpdateWork::None
                } else {
                    let partition_id = index_data.create_partition(partition_key)?;
                    UpdateWork::AddToPartition(partition_id)
                }
            }

            ProcessingPartition::AddToExisting(partition_id) => {
                if is_new_tombstone {
                    UpdateWork::None
                } else {
                    UpdateWork::AddToPartition(partition_id)
                }
            }

            ProcessingPartition::MoveToNew(cur_partition_id, partition_key) => {
                if is_new_tombstone {
                    if is_cur_tombstone {
                        UpdateWork::None
                    } else {
                        UpdateWork::RemoveFromPartition(cur_partition_id)
                    }
                } else {
                    let new_partition_id = index_data.create_partition(partition_key)?;
                    if is_cur_tombstone {
                        UpdateWork::AddToPartition(new_partition_id)
                    } else {
                        UpdateWork::MoveBetweenPartitions {
                            cur: cur_partition_id,
                            new: new_partition_id,
                        }
                    }
                }
            }

            ProcessingPartition::MoveToExisting { cur, new } => {
                if is_cur_tombstone {
                    if is_new_tombstone {
                        UpdateWork::None
                    } else {
                        UpdateWork::AddToPartition(new)
                    }
                } else {
                    if is_new_tombstone {
                        UpdateWork::RemoveFromPartition(cur)
                    } else {
                        UpdateWork::MoveBetweenPartitions { cur, new }
                    }
                }
            }

            ProcessingPartition::MissingKey(cur_partition_id) => {
                *values = None;
                timestamps.first_mut().set_tombstone();
                if is_cur_tombstone {
                    UpdateWork::None
                } else {
                    UpdateWork::RemoveFromPartition(cur_partition_id)
                }
            }

            ProcessingPartition::Missing => {
                // TODO: We don't have current partition_id or new partition_key, which means that we
                // cannot update the index. Let's fix this with retry functionality from VECTOR-726
                debug!("Missing partition, skipping update");
                return Ok(None);
            }
        };
        Ok(Some(work))
    }

    fn is_adding_value(&self) -> bool {
        matches!(
            self,
            UpdateWork::MoveInsidePartition(_)
                | UpdateWork::MoveBetweenPartitions { .. }
                | UpdateWork::AddToPartition(_)
        )
    }

    fn is_inserting_new_row(&self) -> bool {
        matches!(
            self,
            UpdateWork::MoveBetweenPartitions { .. } | UpdateWork::AddToPartition(_)
        )
    }
}

fn update_index(
    cur_primary_id: PrimaryId,
    processing_partition: ProcessingPartition,
    index: &mut Index,
    mut values: Option<SplittingValues>,
    mut timestamps: NonemptyBox<Timestamped<()>>,
) -> anyhow::Result<Vec<Operation>> {
    let mut operations = vec![];

    let Some(mut values_timestamps) = index.values_timestamps.get_mut(cur_primary_id) else {
        bail!(
            "Failed to update value: missing value timestamp \
            for index_id {index_id:?} and primary_id {cur_primary_id:?}",
            index_id = index.index_id,
        )
    };

    let cur_epoch = values_timestamps.epoch();
    let mut compare_timestamps = compare_timestamps(&values_timestamps, timestamps.as_slice())?;
    // At a tie ScyllaDB lets a delete win over a write.
    let wins_tie = processing_partition.is_changing_partitions()
        || (compare_timestamps.is_new_tombstone && !compare_timestamps.is_cur_tombstone);
    if !compare_timestamps.is_newer_timestamp && !(compare_timestamps.is_same_timestamp && wins_tie)
    {
        return Ok(operations);
    }

    if values.is_none() && !compare_timestamps.is_new_tombstone {
        compare_timestamps.is_new_tombstone = true;
        timestamps.first_mut().set_tombstone();
    }

    let Some(work) = UpdateWork::new(
        processing_partition,
        compare_timestamps,
        &mut index.data,
        &mut values,
        &mut timestamps,
    )?
    else {
        return Ok(operations);
    };

    let cur_primary_id = cur_primary_id.new_epoch(cur_epoch);
    let new_epoch = cur_epoch.next();
    let new_primary_id = cur_primary_id.new_epoch(new_epoch);

    values_timestamps.set_epoch(new_epoch);
    update_timestamps(values_timestamps, timestamps)?;

    if let UpdateWork::MoveInsidePartition(partition_id) = work {
        operations.push(Operation::RemoveBeforeAddValue {
            primary_id: cur_primary_id,
            partition_id,
        });
    }

    if let UpdateWork::MoveBetweenPartitions {
        cur: partition_id, ..
    } = work
    {
        operations.push(Operation::RemoveBeforeAddValue {
            primary_id: cur_primary_id,
            partition_id,
        });
        if index
            .data
            .remove_row_from_partition(cur_primary_id, partition_id)
        {
            operations.push(Operation::RemovePartition { partition_id });
        }
    }

    if let Some(values) = values
        && work.is_adding_value()
    {
        let (partition_id, is_update) = match work {
            UpdateWork::MoveInsidePartition(partition_id) => (partition_id, true),
            UpdateWork::MoveBetweenPartitions { new, .. } => (new, true),
            UpdateWork::AddToPartition(partition_id) => (partition_id, false),
            _ => unreachable!(),
        };
        operations.push(match values {
            SplittingValues::Vector(vector) => Operation::AddVector {
                primary_id: new_primary_id,
                partition_id,
                vector,
                is_update,
            },
            SplittingValues::Document(document) => Operation::AddDocument {
                primary_id: new_primary_id,
                partition_id,
                document,
                is_update,
            },
        });

        if work.is_inserting_new_row() {
            index
                .data
                .insert_row_into_partition(new_primary_id, partition_id);
        }
    }

    if let UpdateWork::RemoveFromPartition(partition_id) = work {
        operations.push(Operation::RemoveValue {
            primary_id: cur_primary_id,
            partition_id,
        });
        if index
            .data
            .remove_row_from_partition(cur_primary_id, partition_id)
        {
            operations.push(Operation::RemovePartition { partition_id });
        }
    }

    Ok(operations)
}

/// A trait that defines the add operation for the table.
#[cfg_attr(test, mockall::automock)]
pub(crate) trait TableModify {
    fn upsert(
        &mut self,
        index_key: &IndexKey,
        primary_key: PrimaryKey,
        values: NonemptyBox<Timestamped<DbIndexedValue>>,
    ) -> anyhow::Result<Vec<Operation>>;

    fn delete(
        &mut self,
        index_key: &IndexKey,
        primary_key: PrimaryKey,
        timestamp: Timestamp,
    ) -> anyhow::Result<Vec<Operation>>;
}

impl TableModify for Table {
    #[hotpath::measure]
    fn upsert(
        &mut self,
        index_key: &IndexKey,
        primary_key: PrimaryKey,
        values: NonemptyBox<Timestamped<DbIndexedValue>>,
    ) -> anyhow::Result<Vec<Operation>> {
        self.reserve_primary_ids()?;
        self.reserve_partition_ids()?;

        let index_id = self
            .index_ids
            .get(index_key)
            .copied()
            .ok_or_else(|| anyhow!("Index key {index_key:?} not found"))?;

        let primary_id = self.add_primary_key(&primary_key)?;

        let index = self
            .indexes
            .get_mut(&index_id)
            .ok_or_else(|| anyhow!("Index id {index_id:?} not found"))?;

        let SplitValuesFiltering {
            values,
            timestamps,
            filtering,
        } = split_values_filtering(values)?;

        update_columns(
            primary_id,
            &mut self.columns,
            index
                .nonpk_partition_key_columns()
                .chain(index.filtering_columns.iter()),
            filtering,
        )?;

        let processing_partition = index.data.get_partition_key(
            index_id,
            primary_id,
            &self.primary_keys,
            &self.columns,
        )?;

        update_index(primary_id, processing_partition, index, values, timestamps)
    }

    #[hotpath::measure]
    fn delete(
        &mut self,
        index_key: &IndexKey,
        primary_key: PrimaryKey,
        timestamp: Timestamp,
    ) -> anyhow::Result<Vec<Operation>> {
        // A delete can arrive for a row not seen yet, and then it takes a new primary id
        // to keep the tombstone.
        self.reserve_primary_ids()?;
        self.reserve_partition_ids()?;

        let index_id = self
            .index_ids
            .get(index_key)
            .copied()
            .ok_or_else(|| anyhow!("Index key {index_key:?} not found"))?;

        let primary_id = self.add_primary_key(&primary_key)?;

        let index = self
            .indexes
            .get_mut(&index_id)
            .ok_or_else(|| anyhow!("Index id {index_id:?} not found"))?;

        // remove only filtering columns, as partition key columns cannot be removed
        update_columns(
            primary_id,
            &mut self.columns,
            index.filtering_columns.iter(),
            index
                .filtering_columns
                .iter()
                .map(|_| (timestamp, None))
                .collect(),
        )?;

        let processing_partition = index.data.get_partition_key(
            index_id,
            primary_id,
            &self.primary_keys,
            &self.columns,
        )?;

        update_index(
            primary_id,
            processing_partition,
            index,
            None,
            NonemptyBox::new([Timestamped::new_tombstone(timestamp)]).unwrap(),
        )
    }
}

/// A trait that defines the search operations for the table.
#[cfg_attr(test, mockall::automock)]
pub(crate) trait TableSearch {
    fn index_id(&self, index_key: &IndexKey) -> Option<IndexId>;

    fn partition_id(
        &self,
        index_key: &IndexKey,
        restrictions: Option<Vec<Restriction>>,
    ) -> Option<(PartitionId, Option<Vec<Restriction>>)>;

    fn primary_key(&self, partition_id: PartitionId, primary_id: PrimaryId) -> Option<PrimaryKey>;

    fn is_valid_for(
        &self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        restriction: &Restriction,
    ) -> bool;

    /// Return the stored value of `column` for a single row identified by
    /// `primary_id`, or `None` if it has no stored value (e.g. the
    /// attribute was absent when the row was indexed) or `primary_id` is
    /// invalid.
    fn column_value_for(
        &self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        column: &ColumnName,
    ) -> Option<CqlValue>;

    /// The column indexed by the given index - the one holding the vector.
    /// No value for it is stored in the table (column_value_for() always
    /// returns None for it): it lives in the index itself.
    fn target_column(&self, index_id: IndexId) -> Option<ColumnName>;
}

impl TableSearch for Table {
    #[hotpath::measure]
    fn index_id(&self, index_key: &IndexKey) -> Option<IndexId> {
        self.index_ids.get(index_key).copied()
    }

    #[hotpath::measure]
    fn partition_id(
        &self,
        index_key: &IndexKey,
        restrictions: Option<Vec<Restriction>>,
    ) -> Option<(PartitionId, Option<Vec<Restriction>>)> {
        let index_id = self.index_ids.get(index_key)?;
        let index = self.indexes.get(index_id)?;
        match &index.data {
            IndexData::Global => Some((PartitionId::global(*index_id), restrictions)),
            IndexData::Local {
                partition_key_columns,
                map,
                ..
            } => restrictions
                .and_then(|restrictions| {
                    partition_key_from_restrictions(partition_key_columns.as_slice(), restrictions)
                })
                .and_then(|(partition_key, restrictions)| {
                    map.get(&partition_key)
                        .copied()
                        .map(|partition_id| (partition_id, restrictions))
                }),
        }
    }

    #[hotpath::measure]
    fn primary_key(&self, partition_id: PartitionId, primary_id: PrimaryId) -> Option<PrimaryKey> {
        if !self.is_valid_primary_id(partition_id, primary_id) {
            return None;
        }
        self.primary_keys.get(primary_id).cloned().flatten()
    }

    #[hotpath::measure]
    fn is_valid_for(
        &self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        restriction: &Restriction,
    ) -> bool {
        if !self.is_valid_primary_id(partition_id, primary_id) {
            return false;
        }
        match restriction {
            Restriction::Eq { lhs, rhs } => {
                cql_cmp_single(&self.columns, &self.primary_keys, primary_id, lhs, rhs)
                    .is_some_and(|ord| ord.is_eq())
            }

            Restriction::In { lhs, rhs } => self
                .columns
                .get(lhs)
                .and_then(|column| column.get(primary_id, &self.primary_keys))
                .and_then(|value| {
                    rhs.iter()
                        .filter_map(|rhs| cql_types::cmp(&value, rhs))
                        .any(|ord| ord.is_eq())
                        .then_some(())
                })
                .is_some(),

            Restriction::Lt { lhs, rhs } => {
                cql_cmp_single(&self.columns, &self.primary_keys, primary_id, lhs, rhs)
                    .is_some_and(|ord| ord.is_lt())
            }

            Restriction::Lte { lhs, rhs } => {
                cql_cmp_single(&self.columns, &self.primary_keys, primary_id, lhs, rhs)
                    .is_some_and(|ord| ord.is_le())
            }

            Restriction::Gt { lhs, rhs } => {
                cql_cmp_single(&self.columns, &self.primary_keys, primary_id, lhs, rhs)
                    .is_some_and(|ord| ord.is_gt())
            }

            Restriction::Gte { lhs, rhs } => {
                cql_cmp_single(&self.columns, &self.primary_keys, primary_id, lhs, rhs)
                    .is_some_and(|ord| ord.is_ge())
            }

            Restriction::EqTuple { lhs, rhs } => lhs.iter().zip(rhs.iter()).all(|(lhs, rhs)| {
                cql_cmp_single(&self.columns, &self.primary_keys, primary_id, lhs, rhs)
                    .is_some_and(|ord| ord.is_eq())
            }),

            Restriction::InTuple { lhs, rhs } => {
                let lhs = lhs
                    .iter()
                    .map(|lhs| {
                        self.columns
                            .get(lhs)
                            .and_then(|column| column.get(primary_id, &self.primary_keys))
                    })
                    .collect::<Option<Vec<_>>>();
                lhs.and_then(|lhs| {
                    rhs.iter()
                        .any(|rhs| {
                            lhs.iter().zip(rhs.iter()).all(|(lhs, rhs)| {
                                cql_types::cmp(lhs, rhs).is_some_and(|ord| ord.is_eq())
                            })
                        })
                        .then_some(())
                })
                .is_some()
            }

            Restriction::LtTuple { lhs, rhs } => {
                cql_cmp_tuple(&self.columns, &self.primary_keys, primary_id, lhs, rhs)
                    .is_some_and(|ord| ord.is_lt())
            }

            Restriction::LteTuple { lhs, rhs } => {
                cql_cmp_tuple(&self.columns, &self.primary_keys, primary_id, lhs, rhs)
                    .is_some_and(|ord| ord.is_le())
            }

            Restriction::GtTuple { lhs, rhs } => {
                cql_cmp_tuple(&self.columns, &self.primary_keys, primary_id, lhs, rhs)
                    .is_some_and(|ord| ord.is_gt())
            }

            Restriction::GteTuple { lhs, rhs } => {
                cql_cmp_tuple(&self.columns, &self.primary_keys, primary_id, lhs, rhs)
                    .is_some_and(|ord| ord.is_ge())
            }
        }
    }

    #[hotpath::measure]
    fn column_value_for(
        &self,
        partition_id: PartitionId,
        primary_id: PrimaryId,
        column: &ColumnName,
    ) -> Option<CqlValue> {
        if !self.is_valid_primary_id(partition_id, primary_id) {
            return None;
        }
        self.columns
            .get(column)
            .and_then(|col| col.get(primary_id, &self.primary_keys))
    }

    fn target_column(&self, index_id: IndexId) -> Option<ColumnName> {
        // A vector index has exactly one target column, so its first target
        // column is its only one.
        self.indexes
            .get(&index_id)
            .map(|index| index.target_columns.first().clone())
    }
}

/// Construct a partition key from the given restrictions.
fn partition_key_from_restrictions(
    key_columns: &[ColumnName],
    restrictions: Vec<Restriction>,
) -> Option<(PartitionKey, Option<Vec<Restriction>>)> {
    key_columns
        .iter()
        .map(|column| {
            restrictions
                .iter()
                .find_map(|restriction| match restriction {
                    Restriction::Eq { lhs, rhs } if lhs == column => Some(rhs.clone()),
                    _ => None,
                })
        })
        .collect::<Option<PartitionKey>>()
        .map(|partition_key| {
            (
                partition_key,
                restrictions
                    .into_iter()
                    .filter(|restriction| {
                        !matches!(
                            restriction,
                            Restriction::Eq { lhs, .. } if key_columns.contains(lhs)
                        )
                    })
                    .collect_vec()
                    .pipe(|restrictions| {
                        if restrictions.is_empty() {
                            None
                        } else {
                            Some(restrictions)
                        }
                    }),
            )
        })
}

/// Compare a column value for a given primary_id with a CqlValue.
fn cql_cmp_single(
    columns: &BTreeMap<ColumnName, Column>,
    primary_keys: &ColumnVec<PrimaryId, Option<PrimaryKey>>,
    primary_id: PrimaryId,
    lhs: &ColumnName,
    rhs: &CqlValue,
) -> Option<Ordering> {
    columns
        .get(lhs)
        .and_then(|column| column.get(primary_id, primary_keys))
        .and_then(|value| cql_types::cmp(&value, rhs))
}

/// Returns the ordering of the first non-equal pair, or None if all pairs are equal.
fn cql_cmp_tuple(
    columns: &BTreeMap<ColumnName, Column>,
    primary_keys: &ColumnVec<PrimaryId, Option<PrimaryKey>>,
    primary_id: PrimaryId,
    lhs: &[ColumnName],
    rhs: &[CqlValue],
) -> Option<Ordering> {
    lhs.iter()
        .zip(rhs.iter())
        .map(|(lhs, rhs)| cql_cmp_single(columns, primary_keys, primary_id, lhs, rhs))
        .find(|ord| ord.is_none() || ord.is_some_and(|ord| !ord.is_eq()))
        .or(Some(Some(Ordering::Equal)))
        .flatten()
}

#[derive(Clone, Debug)]
pub(crate) enum Operation {
    AddVector {
        primary_id: PrimaryId,
        partition_id: PartitionId,
        vector: Vector,
        is_update: bool,
    },
    AddDocument {
        primary_id: PrimaryId,
        partition_id: PartitionId,
        document: String,
        is_update: bool,
    },
    RemoveBeforeAddValue {
        primary_id: PrimaryId,
        partition_id: PartitionId,
    },
    RemoveValue {
        primary_id: PrimaryId,
        partition_id: PartitionId,
    },
    RemovePartition {
        partition_id: PartitionId,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flow() {
        for partition_key_columns in [
            None,
            NonemptyArc::new(["pk"]),
            NonemptyArc::new(["pk", "c1"]),
            NonemptyArc::new(["pk", "c1", "f"]),
            NonemptyArc::new(["pk", "f"]),
            NonemptyArc::new(["pk", "f", "c1"]),
            NonemptyArc::new(["c1"]),
            NonemptyArc::new(["c1", "pk"]),
            NonemptyArc::new(["c1", "pk", "f"]),
            NonemptyArc::new(["c1", "f"]),
            NonemptyArc::new(["c1", "f", "pk"]),
            NonemptyArc::new(["f"]),
            NonemptyArc::new(["f", "pk"]),
            NonemptyArc::new(["f", "pk", "c1"]),
            NonemptyArc::new(["f", "c1"]),
            NonemptyArc::new(["f", "c1", "pk"]),
        ] {
            dbg!(&partition_key_columns);
            let v_pk = CqlValue::Int(1);
            let v_c1 = CqlValue::Int(1);
            let v_f = Timestamped::new(
                Timestamp::from_millis(100),
                Some(DbIndexedValue::Filtering(CqlValue::Int(1))),
            );
            let pk = |c2| -> PrimaryKey { [v_pk.clone(), v_c1.clone(), CqlValue::Int(c2)].into() };
            let values = |millis, vector: Option<[f32; 3]>| {
                NonemptyBox::<Timestamped<DbIndexedValue>>::new([
                    Timestamped::new(
                        Timestamp::from_millis(millis),
                        vector.map(|vector| {
                            DbIndexedValue::Vector(vector.into_iter().collect_vec().into())
                        }),
                    ),
                    v_f.clone(),
                ])
                .unwrap()
            };

            let filtering_columns: Arc<[_]> = if let Some(partition_key_columns) =
                &partition_key_columns
                && partition_key_columns.contains(&"f".into())
            {
                Arc::new(["f".into()])
            } else {
                Arc::new([])
            };
            let index_key = IndexKey::new(&"ks".into(), &"idx".into());
            let mut table = Table::new(
                index_key.clone(),
                NonemptyArc::new(["pk", "c1", "c2"]).unwrap(),
                NonZeroUsize::new(1).unwrap(),
                partition_key_columns.clone(),
                NonemptyArc::new(["embedding"]).unwrap(),
                filtering_columns,
                Arc::new(
                    [
                        ("pk".into(), NativeType::Int),
                        ("c1".into(), NativeType::Int),
                        ("c2".into(), NativeType::Int),
                        ("f".into(), NativeType::Int),
                    ]
                    .into_iter()
                    .collect(),
                ),
            )
            .unwrap();

            // insert first vector
            let operations = table
                .upsert(&index_key, pk(1), values(100, Some([0.1, 0.2, 0.3])))
                .unwrap();
            assert_eq!(operations.len(), 1);
            let (primary_id11, partition_id11) = match operations.first().unwrap() {
                Operation::AddVector {
                    primary_id,
                    partition_id,
                    vector,
                    is_update: false,
                } => {
                    assert_eq!(vector, &vec![0.1, 0.2, 0.3].into());
                    (*primary_id, *partition_id)
                }
                _ => panic!("Expected AddValue operation"),
            };

            // insert second vector
            let operations = table
                .upsert(&index_key, pk(2), values(100, Some([0.2, 0.2, 0.3])))
                .unwrap();
            assert_eq!(operations.len(), 1);
            let (primary_id21, partition_id21) = match operations.first().unwrap() {
                Operation::AddVector {
                    primary_id,
                    partition_id,
                    vector,
                    is_update: false,
                } => {
                    assert_eq!(vector, &vec![0.2, 0.2, 0.3].into());
                    (*primary_id, *partition_id)
                }
                _ => panic!("Expected AddValue operation"),
            };
            assert_ne!(primary_id11, primary_id21);
            assert_eq!(partition_id11, partition_id21);

            // insert third vector
            let operations = table
                .upsert(&index_key, pk(3), values(100, Some([0.3, 0.2, 0.3])))
                .unwrap();
            assert_eq!(operations.len(), 1);
            let (primary_id31, partition_id31) = match operations.first().unwrap() {
                Operation::AddVector {
                    primary_id,
                    partition_id,
                    vector,
                    is_update: false,
                } => {
                    assert_eq!(vector, &vec![0.3, 0.2, 0.3].into());
                    (*primary_id, *partition_id)
                }
                _ => panic!("Expected AddValue operation"),
            };
            assert_ne!(primary_id11, primary_id31);
            assert_ne!(primary_id21, primary_id31);
            assert_eq!(partition_id11, partition_id31);
            assert_eq!(partition_id21, partition_id31);

            assert_eq!(
                table.primary_key(partition_id11, primary_id11).unwrap(),
                [CqlValue::Int(1), CqlValue::Int(1), CqlValue::Int(1)].into()
            );
            assert_eq!(
                table.primary_key(partition_id11, primary_id21).unwrap(),
                [CqlValue::Int(1), CqlValue::Int(1), CqlValue::Int(2)].into()
            );
            assert_eq!(
                table.primary_key(partition_id11, primary_id31).unwrap(),
                [CqlValue::Int(1), CqlValue::Int(1), CqlValue::Int(3)].into()
            );

            assert!(table.is_valid_for(
                partition_id11,
                primary_id11,
                &Restriction::Eq {
                    lhs: "c2".into(),
                    rhs: CqlValue::Int(1)
                }
            ));
            assert!(table.is_valid_for(
                partition_id21,
                primary_id21,
                &Restriction::Eq {
                    lhs: "c2".into(),
                    rhs: CqlValue::Int(2)
                }
            ));
            assert!(table.is_valid_for(
                partition_id31,
                primary_id31,
                &Restriction::Eq {
                    lhs: "c2".into(),
                    rhs: CqlValue::Int(3)
                }
            ));

            // insert second vector with older timestamp - should not update the vector
            let operations = table
                .upsert(&index_key, pk(2), values(50, Some([0.2, 0.2, 0.3])))
                .unwrap();
            assert_eq!(operations.len(), 0);

            // insert second vector with newer timestamp - should update the vector
            let operations = table
                .upsert(&index_key, pk(2), values(150, Some([0.5, 0.5, 0.3])))
                .unwrap();
            assert_eq!(operations.len(), 2);
            let (primary_id22, partition_id22) = match operations.first().unwrap() {
                Operation::RemoveBeforeAddValue {
                    primary_id,
                    partition_id,
                } => (*primary_id, *partition_id),
                _ => panic!("Expected RemoveBeforeAddValue operation"),
            };
            assert_eq!(primary_id22, primary_id21);
            assert_eq!(partition_id22, partition_id21);
            let (primary_id22, partition_id22) = match operations.get(1).unwrap() {
                Operation::AddVector {
                    primary_id,
                    partition_id,
                    vector,
                    is_update: true,
                } => {
                    assert_eq!(vector, &vec![0.5, 0.5, 0.3].into());
                    (*primary_id, *partition_id)
                }
                _ => panic!("Expected AddValue operation"),
            };
            assert_ne!(primary_id22, primary_id21);
            assert_eq!(partition_id22, partition_id21);

            assert!(table.primary_key(partition_id21, primary_id21).is_none());
            assert_eq!(
                table.primary_key(partition_id22, primary_id22).unwrap(),
                pk(2),
            );

            // remove first vector
            let operations = table.upsert(&index_key, pk(1), values(200, None)).unwrap();
            assert_eq!(operations.len(), 1);
            let (primary_id13, partition_id13) = match operations.first().unwrap() {
                Operation::RemoveValue {
                    primary_id,
                    partition_id,
                } => (*primary_id, *partition_id),
                _ => panic!("Expected RemoveValue operation"),
            };
            assert_eq!(primary_id13, primary_id11);
            assert_eq!(partition_id13, partition_id11);
            assert!(table.primary_key(partition_id13, primary_id13).is_none());

            // remove second vector
            let operations = table.upsert(&index_key, pk(2), values(200, None)).unwrap();
            assert_eq!(operations.len(), 1);
            let (primary_id23, partition_id23) = match operations.first().unwrap() {
                Operation::RemoveValue {
                    primary_id,
                    partition_id,
                } => (*primary_id, *partition_id),
                _ => panic!("Expected RemoveValue operation"),
            };
            assert_eq!(primary_id23, primary_id22);
            assert_eq!(partition_id23, partition_id22);
            assert!(table.primary_key(partition_id23, primary_id23).is_none());

            // remove third vector
            let operations = table.upsert(&index_key, pk(3), values(200, None)).unwrap();
            if partition_key_columns.is_none() {
                assert_eq!(operations.len(), 1);
            } else {
                assert_eq!(operations.len(), 2);
            }
            let (primary_id33, partition_id33) = match operations.first().unwrap() {
                Operation::RemoveValue {
                    primary_id,
                    partition_id,
                } => (*primary_id, *partition_id),
                _ => panic!("Expected RemoveValue operation"),
            };
            assert_eq!(primary_id33, primary_id31);
            assert_eq!(partition_id33, partition_id31);
            assert!(table.primary_key(partition_id33, primary_id33).is_none());
            if partition_key_columns.is_some() {
                let partition_id33 = match operations.get(1).unwrap() {
                    Operation::RemovePartition { partition_id } => *partition_id,
                    _ => panic!("Expected RemovePartition operation"),
                };
                assert_eq!(partition_id33, partition_id31);
            }
        }
    }

    #[test]
    fn column_value_for_returns_stored_value() {
        let index_key = IndexKey::new(&"ks".into(), &"idx".into());
        let filtering_columns: Arc<[_]> = Arc::new(["color".into(), "size".into()]);
        let mut table = Table::new(
            index_key.clone(),
            NonemptyArc::new(["pk"]).unwrap(),
            NonZeroUsize::new(1).unwrap(),
            None,
            NonemptyArc::new(["embedding"]).unwrap(),
            filtering_columns,
            Arc::new(
                [
                    ("pk".into(), NativeType::Int),
                    ("color".into(), NativeType::Text),
                    ("size".into(), NativeType::Int),
                ]
                .into_iter()
                .collect(),
            ),
        )
        .unwrap();

        let values = |color: Option<CqlValue>, size: Option<CqlValue>| {
            NonemptyBox::<Timestamped<DbIndexedValue>>::new([
                Timestamped::new(
                    Timestamp::from_millis(100),
                    Some(DbIndexedValue::Vector(vec![0.1, 0.2, 0.3].into())),
                ),
                Timestamped::new(
                    Timestamp::from_millis(100),
                    color.map(DbIndexedValue::Filtering),
                ),
                Timestamped::new(
                    Timestamp::from_millis(100),
                    size.map(DbIndexedValue::Filtering),
                ),
            ])
            .unwrap()
        };

        let operations = table
            .upsert(
                &index_key,
                [CqlValue::Int(1)].into(),
                values(
                    Some(CqlValue::Text("red".to_string())),
                    Some(CqlValue::Int(42)),
                ),
            )
            .unwrap();
        let (primary_id1, partition_id1) = match operations.first().unwrap() {
            Operation::AddVector {
                primary_id,
                partition_id,
                ..
            } => (*primary_id, *partition_id),
            _ => panic!("Expected AddVector operation"),
        };

        // "color" has no stored value for this row (e.g. it was absent when
        // the row was indexed), "size" does.
        let operations = table
            .upsert(
                &index_key,
                [CqlValue::Int(2)].into(),
                values(None, Some(CqlValue::Int(7))),
            )
            .unwrap();
        let (primary_id2, partition_id2) = match operations.first().unwrap() {
            Operation::AddVector {
                primary_id,
                partition_id,
                ..
            } => (*primary_id, *partition_id),
            _ => panic!("Expected AddVector operation"),
        };

        // A stored column value is returned.
        assert_eq!(
            table.column_value_for(partition_id1, primary_id1, &"color".into()),
            Some(CqlValue::Text("red".to_string()))
        );
        assert_eq!(
            table.column_value_for(partition_id1, primary_id1, &"size".into()),
            Some(CqlValue::Int(42))
        );

        // A column with no stored value for this row is reported as `None`,
        // not a placeholder value.
        assert_eq!(
            table.column_value_for(partition_id2, primary_id2, &"color".into()),
            None
        );
        assert_eq!(
            table.column_value_for(partition_id2, primary_id2, &"size".into()),
            Some(CqlValue::Int(7))
        );

        // A primary-key column resolves through the same method.
        assert_eq!(
            table.column_value_for(partition_id1, primary_id1, &"pk".into()),
            Some(CqlValue::Int(1))
        );

        // An invalid (never allocated) primary_id returns `None` rather
        // than stale or default values.
        assert_eq!(
            table.column_value_for(partition_id1, PrimaryId::from(9999), &"color".into()),
            None
        );
    }

    #[test]
    fn global_add_remove_multiple_add() {
        let pk1 = PrimaryKey::from([CqlValue::Int(1)]);
        let pk2 = PrimaryKey::from([CqlValue::Int(2)]);
        let vector_orig: Vector = vec![1.0, 2.0, 3.0].into();
        let values = |ts| {
            NonemptyBox::new([Timestamped::new(
                Timestamp::from_millis(ts),
                Some(DbIndexedValue::Vector(vector_orig.clone())),
            )])
            .unwrap()
        };

        let index_key = IndexKey::new(&"ks".into(), &"idx".into());
        let mut table = Table::new(
            index_key.clone(),
            NonemptyArc::new(["p"]).unwrap(),
            NonZeroUsize::new(1).unwrap(),
            None,
            NonemptyArc::new(["embedding"]).unwrap(),
            Arc::new([]),
            Arc::new([("p".into(), NativeType::Int)].into_iter().collect()),
        )
        .unwrap();

        // insert the vector pk1
        let mut operations = table.upsert(&index_key, pk1.clone(), values(1)).unwrap();
        assert_eq!(operations.len(), 1);
        let (primary_id1, partition_id1) = match operations.remove(0) {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update: false,
            } => {
                assert_eq!(&vector, &vector_orig);
                (primary_id, partition_id)
            }
            _ => panic!("Expected AddVector operation"),
        };
        assert_eq!(
            &table.primary_key(partition_id1, primary_id1).unwrap(),
            &pk1
        );

        // insert the vector pk2
        let mut operations = table.upsert(&index_key, pk2.clone(), values(2)).unwrap();
        assert_eq!(operations.len(), 1);
        let (primary_id2, partition_id2) = match operations.remove(0) {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update: false,
            } => {
                assert_eq!(&vector, &vector_orig);
                (primary_id, partition_id)
            }
            _ => panic!("Expected AddVector operation"),
        };
        assert_ne!(primary_id1, primary_id2);
        assert_eq!(partition_id1, partition_id2);
        assert_eq!(
            &table.primary_key(partition_id2, primary_id2).unwrap(),
            &pk2
        );

        // remove the vector
        let mut operations = table
            .delete(&index_key, pk2.clone(), Timestamp::from_millis(3))
            .unwrap();
        assert_eq!(operations.len(), 1);
        match operations.remove(0) {
            Operation::RemoveValue {
                primary_id,
                partition_id,
            } => {
                assert_eq!(primary_id, primary_id2);
                assert_eq!(partition_id, partition_id2);
            }
            _ => panic!("Expected RemoveValue operation"),
        };
        assert!(table.primary_key(partition_id2, primary_id2).is_none());

        // insert the vector pk2
        let mut operations = table.upsert(&index_key, pk2.clone(), values(4)).unwrap();
        assert_eq!(operations.len(), 1);
        let (primary_id3, partition_id3) = match operations.remove(0) {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update: false,
            } => {
                assert_eq!(&vector, &vector_orig);
                (primary_id, partition_id)
            }
            _ => panic!("Expected AddVector operation"),
        };
        assert_ne!(primary_id2, primary_id3);
        assert_eq!(partition_id2, partition_id3);
        assert_eq!(
            &table.primary_key(partition_id3, primary_id3).unwrap(),
            &pk2
        );

        let mut primary_id_prev = primary_id3;
        for it in 0..10 {
            // upsert the vector with a new value
            let mut operations = table
                .upsert(&index_key, pk2.clone(), values(5 + it))
                .unwrap();
            assert_eq!(operations.len(), 2);
            match operations.remove(0) {
                Operation::RemoveBeforeAddValue {
                    primary_id,
                    partition_id,
                } => {
                    assert_eq!(primary_id, primary_id_prev);
                    assert_eq!(partition_id, partition_id3);
                }
                _ => panic!("Expected RemoveBeforeAddValue operation"),
            };
            let (primary_id4, partition_id4) = match operations.remove(0) {
                Operation::AddVector {
                    primary_id,
                    partition_id,
                    vector,
                    is_update: true,
                } => {
                    assert_eq!(&vector, &vector_orig);
                    (primary_id, partition_id)
                }
                _ => panic!("Expected AddValue operation"),
            };
            assert_ne!(primary_id_prev, primary_id4);
            assert_eq!(partition_id3, partition_id4);
            assert!(table.primary_key(partition_id3, primary_id_prev).is_none());
            assert_eq!(
                &table.primary_key(partition_id4, primary_id4).unwrap(),
                &pk2
            );
            primary_id_prev = primary_id4;
        }
    }

    #[test]
    fn upsert_delete_filtering_column() {
        let vector_orig: Vector = vec![1.0].into();
        let filtering = CqlValue::Int(2);
        let values = |ts1, ts2| {
            NonemptyBox::new([
                Timestamped::new(
                    Timestamp::from_millis(ts1),
                    Some(DbIndexedValue::Vector(vector_orig.clone())),
                ),
                Timestamped::new(
                    Timestamp::from_millis(ts2),
                    Some(DbIndexedValue::Filtering(filtering.clone())),
                ),
            ])
            .unwrap()
        };

        for (pk, primary_key_columns, partition_key_columns) in [
            (
                PrimaryKey::from([CqlValue::Int(1)]),
                NonemptyArc::new([ColumnName::from("p")]).unwrap(),
                None,
            ),
            (
                PrimaryKey::from([CqlValue::Int(1), CqlValue::Int(1)]),
                NonemptyArc::new([ColumnName::from("p"), ColumnName::from("c")]).unwrap(),
                Some(NonemptyArc::new([ColumnName::from("p")]).unwrap()),
            ),
        ] {
            dbg!(&primary_key_columns);
            let index_key = IndexKey::new(&"ks".into(), &"idx".into());
            let mut table = Table::new(
                index_key.clone(),
                primary_key_columns,
                NonZeroUsize::new(1).unwrap(),
                partition_key_columns,
                NonemptyArc::new(["embedding"]).unwrap(),
                Arc::new(["f".into()]),
                Arc::new(
                    [
                        ("p".into(), NativeType::Int),
                        ("c".into(), NativeType::Int),
                        ("f".into(), NativeType::Int),
                    ]
                    .into_iter()
                    .collect(),
                ),
            )
            .unwrap();

            // insert the vector pk1
            let mut operations = table
                .upsert(&index_key, pk.clone(), values(10, 20))
                .unwrap();
            assert_eq!(operations.len(), 1);
            let (primary_id, partition_id) = match operations.remove(0) {
                Operation::AddVector {
                    primary_id,
                    partition_id,
                    vector,
                    is_update: false,
                } => {
                    assert_eq!(&vector, &vector_orig);
                    (primary_id, partition_id)
                }
                _ => panic!("Expected AddVector operation"),
            };
            assert_eq!(&table.primary_key(partition_id, primary_id).unwrap(), &pk);
            assert_eq!(
                table
                    .columns
                    .get(&"f".into())
                    .unwrap()
                    .get(primary_id, &table.primary_keys),
                Some(filtering.clone())
            );

            // remove the vector with timestamp in the past - should not remove the filtering value
            _ = table
                .delete(&index_key, pk.clone(), Timestamp::from_millis(3))
                .unwrap();
            assert_eq!(&table.primary_key(partition_id, primary_id).unwrap(), &pk);
            assert_eq!(
                table
                    .columns
                    .get(&"f".into())
                    .unwrap()
                    .get(primary_id, &table.primary_keys),
                Some(filtering.clone())
            );

            // remove the vector with timestamp in the future - should remove the filtering value
            _ = table
                .delete(&index_key, pk.clone(), Timestamp::from_millis(300))
                .unwrap();
            assert!(
                table
                    .columns
                    .get(&"f".into())
                    .unwrap()
                    .get(primary_id, &table.primary_keys)
                    .is_none(),
            );
        }
    }

    #[test]
    fn upsert_and_delete_unordered() {
        let vector_orig: Vector = vec![1.0].into();
        let values = |ts| {
            NonemptyBox::new([Timestamped::new(
                Timestamp::from_millis(ts),
                Some(DbIndexedValue::Vector(vector_orig.clone())),
            )])
            .unwrap()
        };

        for (pk, primary_key_columns, partition_key_columns) in [
            (
                PrimaryKey::from([CqlValue::Int(1)]),
                NonemptyArc::new([ColumnName::from("p")]).unwrap(),
                None,
            ),
            (
                PrimaryKey::from([CqlValue::Int(1), CqlValue::Int(1)]),
                NonemptyArc::new([ColumnName::from("p"), ColumnName::from("c")]).unwrap(),
                Some(NonemptyArc::new([ColumnName::from("p")]).unwrap()),
            ),
        ] {
            dbg!(&primary_key_columns);
            let index_key = IndexKey::new(&"ks".into(), &"idx".into());
            let mut table = Table::new(
                index_key.clone(),
                primary_key_columns,
                NonZeroUsize::new(1).unwrap(),
                partition_key_columns,
                NonemptyArc::new(["embedding"]).unwrap(),
                Arc::new([]),
                Arc::new(
                    [("p".into(), NativeType::Int), ("c".into(), NativeType::Int)]
                        .into_iter()
                        .collect(),
                ),
            )
            .unwrap();

            // delete the vector
            let operations = table
                .delete(&index_key, pk.clone(), Timestamp::from_millis(20))
                .unwrap();
            assert_eq!(operations.len(), 0);

            // insert the vector with timestamp in the past - should'n update the vector
            let operations = table.upsert(&index_key, pk.clone(), values(10)).unwrap();
            assert_eq!(operations.len(), 0);

            // delete the vector in the future
            let operations = table
                .delete(&index_key, pk.clone(), Timestamp::from_millis(40))
                .unwrap();
            assert_eq!(operations.len(), 0);

            // insert the vector with timestamp in between the two deletes - should'n update the
            // vector
            let operations = table.upsert(&index_key, pk.clone(), values(30)).unwrap();
            assert_eq!(operations.len(), 0);

            // insert the vector with timestamp after the last delete - should update the
            // vector
            let operations = table.upsert(&index_key, pk.clone(), values(50)).unwrap();
            assert_eq!(operations.len(), 1);

            // delete the vector before the last upsert - should not delete the vector
            let operations = table
                .delete(&index_key, pk.clone(), Timestamp::from_millis(45))
                .unwrap();
            assert_eq!(operations.len(), 0);
        }
    }

    fn table_with_a_row_written_at(timestamp: Timestamp) -> (Table, IndexKey, PrimaryKey) {
        let index_key = IndexKey::new(&"ks".into(), &"idx".into());
        let mut table = Table::new(
            index_key.clone(),
            NonemptyArc::new([ColumnName::from("p")]).unwrap(),
            NonZeroUsize::new(1).unwrap(),
            None,
            NonemptyArc::new(["embedding"]).unwrap(),
            Arc::new([]),
            Arc::new([("p".into(), NativeType::Int)].into_iter().collect()),
        )
        .unwrap();
        let pk = PrimaryKey::from([CqlValue::Int(1)]);
        let operations = table
            .upsert(&index_key, pk.clone(), vector_written_at(timestamp))
            .unwrap();
        assert!(
            matches!(operations.last(), Some(Operation::AddVector { .. })),
            "{operations:?}"
        );
        (table, index_key, pk)
    }

    fn vector_written_at(timestamp: Timestamp) -> NonemptyBox<Timestamped<DbIndexedValue>> {
        NonemptyBox::new([Timestamped::new(
            timestamp,
            Some(DbIndexedValue::Vector(vec![1.0].into())),
        )])
        .unwrap()
    }

    #[test]
    fn delete_at_the_write_timestamp_removes_the_row() {
        let timestamp = Timestamp::from_millis(10);
        let (mut table, index_key, pk) = table_with_a_row_written_at(timestamp);

        // In ScyllaDB a delete wins over a write with the same timestamp.
        let operations = table.delete(&index_key, pk.clone(), timestamp).unwrap();
        assert!(
            matches!(operations.first(), Some(Operation::RemoveValue { .. })),
            "the delete was ignored: {operations:?}"
        );

        // The write doesn't come back, whichever of the two arrives again.
        let operations = table
            .upsert(&index_key, pk.clone(), vector_written_at(timestamp))
            .unwrap();
        assert!(operations.is_empty(), "{operations:?}");
        let operations = table.delete(&index_key, pk, timestamp).unwrap();
        assert!(operations.is_empty(), "{operations:?}");
    }

    #[test]
    fn null_value_at_the_write_timestamp_removes_the_row() {
        let timestamp = Timestamp::from_millis(10);
        let (mut table, index_key, pk) = table_with_a_row_written_at(timestamp);

        let null = NonemptyBox::new([Timestamped::new(timestamp, None)]).unwrap();
        let operations = table.upsert(&index_key, pk, null).unwrap();
        assert!(
            matches!(operations.first(), Some(Operation::RemoveValue { .. })),
            "the null value was ignored: {operations:?}"
        );
    }

    #[test]
    fn delete_at_the_write_timestamp_removes_filtering_values() {
        let index_key = IndexKey::new(&"ks".into(), &"idx".into());
        let mut table = Table::new(
            index_key.clone(),
            NonemptyArc::new([ColumnName::from("p")]).unwrap(),
            NonZeroUsize::new(1).unwrap(),
            None,
            NonemptyArc::new(["embedding"]).unwrap(),
            Arc::new(["f".into()]),
            Arc::new(
                [("p".into(), NativeType::Int), ("f".into(), NativeType::Int)]
                    .into_iter()
                    .collect(),
            ),
        )
        .unwrap();
        let pk = PrimaryKey::from([CqlValue::Int(1)]);
        let row = |vector_timestamp, filtering: Timestamped<DbIndexedValue>| {
            NonemptyBox::new([
                Timestamped::new(
                    vector_timestamp,
                    Some(DbIndexedValue::Vector(vec![1.0].into())),
                ),
                filtering,
            ])
            .unwrap()
        };
        let timestamp = Timestamp::from_millis(10);
        let filtering_value =
            Timestamped::new(timestamp, Some(DbIndexedValue::Filtering(CqlValue::Int(1))));

        table
            .upsert(&index_key, pk.clone(), row(timestamp, filtering_value))
            .unwrap();
        table.delete(&index_key, pk.clone(), timestamp).unwrap();

        // The row is written again without the filtering value and read by the full scan, where
        // a null value has no timestamp.
        let operations = table
            .upsert(
                &index_key,
                pk,
                row(
                    Timestamp::from_millis(20),
                    Timestamped::new(Timestamp::MIN, None),
                ),
            )
            .unwrap();
        let Some(Operation::AddVector {
            primary_id,
            partition_id,
            ..
        }) = operations.last()
        else {
            panic!("the row was not added again: {operations:?}");
        };
        assert_eq!(
            table.column_value_for(*partition_id, *primary_id, &"f".into()),
            None
        );
    }

    #[test]
    fn delete_older_than_the_write_is_ignored() {
        let (mut table, index_key, pk) = table_with_a_row_written_at(Timestamp::from_millis(10));

        let operations = table
            .delete(&index_key, pk, Timestamp::from_millis(9))
            .unwrap();
        assert!(operations.is_empty(), "{operations:?}");
    }

    #[test]
    fn delete_unseen_keys_beyond_reserved_ids() {
        let values = |ts| {
            NonemptyBox::new([Timestamped::new(
                Timestamp::from_millis(ts),
                Some(DbIndexedValue::Vector(vec![1.0].into())),
            )])
            .unwrap()
        };

        for (pk, primary_key_columns, partition_key_columns) in [
            (
                (|i| PrimaryKey::from([CqlValue::Int(i)])) as fn(i32) -> PrimaryKey,
                NonemptyArc::new([ColumnName::from("p")]).unwrap(),
                None,
            ),
            (
                |i| PrimaryKey::from([CqlValue::Int(i), CqlValue::Int(i)]),
                NonemptyArc::new([ColumnName::from("p"), ColumnName::from("c")]).unwrap(),
                Some(NonemptyArc::new([ColumnName::from("p")]).unwrap()),
            ),
        ] {
            dbg!(&primary_key_columns);
            let index_key = IndexKey::new(&"ks".into(), &"idx".into());
            let mut table = Table::new(
                index_key.clone(),
                primary_key_columns,
                NonZeroUsize::new(1).unwrap(),
                partition_key_columns,
                NonemptyArc::new(["embedding"]).unwrap(),
                Arc::new([]),
                Arc::new(
                    [("p".into(), NativeType::Int), ("c".into(), NativeType::Int)]
                        .into_iter()
                        .collect(),
                ),
            )
            .unwrap();

            // CDC deletes of rows the full scan hasn't read yet: each one takes a new primary
            // id, so they use up the ids reserved at creation and must reserve more
            let last = Table::INCREMENT_SIZE as i32;
            for i in 0..=last {
                let operations = table
                    .delete(&index_key, pk(i), Timestamp::from_millis(20))
                    .unwrap();
                assert_eq!(operations.len(), 0);
            }

            // the full scan read the last row before it was deleted - the delete must still win
            let operations = table.upsert(&index_key, pk(last), values(10)).unwrap();
            assert_eq!(operations.len(), 0);
        }
    }

    #[test]
    fn change_nonpk_partition_key_column() {
        let vector_orig: Vector = vec![1.0].into();
        let values = |ts1, ts2, rc: Option<_>| {
            NonemptyBox::new([
                Timestamped::new(
                    Timestamp::from_millis(ts1),
                    Some(DbIndexedValue::Vector(vector_orig.clone())),
                ),
                Timestamped::new(
                    Timestamp::from_millis(ts2),
                    rc.map(|rc| DbIndexedValue::Filtering(CqlValue::Int(rc))),
                ),
            ])
            .unwrap()
        };

        let pk1 = PrimaryKey::from([CqlValue::Int(1), CqlValue::Int(1)]);
        let pk2 = PrimaryKey::from([CqlValue::Int(1), CqlValue::Int(2)]);
        let primary_key_columns =
            NonemptyArc::new([ColumnName::from("pk"), ColumnName::from("ck")]).unwrap();
        let partition_key_columns = Some(NonemptyArc::new([ColumnName::from("rc")]).unwrap());

        let index_key = IndexKey::new(&"ks".into(), &"idx".into());
        let mut table = Table::new(
            index_key.clone(),
            primary_key_columns,
            NonZeroUsize::new(1).unwrap(),
            partition_key_columns,
            NonemptyArc::new(["embedding"]).unwrap(),
            Arc::new([]),
            Arc::new(
                [
                    ("pk".into(), NativeType::Int),
                    ("ck".into(), NativeType::Int),
                    ("rc".into(), NativeType::Int),
                ]
                .into_iter()
                .collect(),
            ),
        )
        .unwrap();

        // insert two vectors with different partition key column values
        let mut operations = table
            .upsert(&index_key, pk1.clone(), values(1, 1, Some(1)))
            .unwrap();
        assert_eq!(operations.len(), 1);
        let (primary_id1, partition_id1) = match operations.remove(0) {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update: false,
            } => {
                assert_eq!(&vector, &vector_orig);
                (primary_id, partition_id)
            }
            _ => panic!("Expected AddVector operation"),
        };
        let mut operations = table
            .upsert(&index_key, pk2.clone(), values(1, 1, Some(2)))
            .unwrap();
        assert_eq!(operations.len(), 1);
        let (primary_id2, partition_id2) = match operations.remove(0) {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update: false,
            } => {
                assert_ne!(primary_id1, primary_id);
                assert_ne!(partition_id1, partition_id);
                assert_eq!(&vector, &vector_orig);
                (primary_id, partition_id)
            }
            _ => panic!("Expected AddValue operation"),
        };

        // update the second vector - move to the separate partition
        let mut operations = table
            .upsert(&index_key, pk2.clone(), values(2, 2, Some(3)))
            .unwrap();
        assert_eq!(operations.len(), 3);
        match operations.remove(0) {
            Operation::RemoveBeforeAddValue {
                primary_id,
                partition_id,
            } => {
                assert_eq!(primary_id, primary_id2);
                assert_eq!(partition_id, partition_id2);
            }
            _ => panic!("Expected RemoveBeforeAddValue operation"),
        };
        match operations.remove(0) {
            Operation::RemovePartition { partition_id } => {
                assert_eq!(partition_id, partition_id2);
            }
            _ => panic!("Expected RemovePartition operation"),
        };
        let (primary_id2, partition_id2_new) = match operations.remove(0) {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update: true,
            } => {
                assert_ne!(primary_id, primary_id1);
                assert_ne!(primary_id, primary_id2);
                assert_ne!(partition_id, partition_id1);
                assert_ne!(partition_id, partition_id2);
                assert_eq!(&vector, &vector_orig);
                (primary_id, partition_id)
            }
            _ => panic!("Expected AddVector operation"),
        };
        let partition_id2 = partition_id2_new;

        // update the second vector - move to the first partition
        let mut operations = table
            .upsert(&index_key, pk2.clone(), values(3, 3, Some(1)))
            .unwrap();
        assert_eq!(operations.len(), 3);
        match operations.remove(0) {
            Operation::RemoveBeforeAddValue {
                primary_id,
                partition_id,
            } => {
                assert_eq!(primary_id, primary_id2);
                assert_eq!(partition_id, partition_id2);
            }
            _ => panic!("Expected RemoveBeforeAddValue operation"),
        };
        match operations.remove(0) {
            Operation::RemovePartition { partition_id } => {
                assert_eq!(partition_id, partition_id2);
            }
            _ => panic!("Expected RemovePartition operation"),
        };
        let (primary_id2, partition_id2_new) = match operations.remove(0) {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update: true,
            } => {
                assert_ne!(primary_id, primary_id1);
                assert_ne!(primary_id, primary_id2);
                assert_eq!(partition_id, partition_id1);
                assert_eq!(&vector, &vector_orig);
                (primary_id, partition_id)
            }
            _ => panic!("Expected AddVector operation"),
        };
        let partition_id2 = partition_id2_new;

        // update the second vector - move to the separate partition again
        let mut operations = table
            .upsert(&index_key, pk2.clone(), values(4, 4, Some(4)))
            .unwrap();
        assert_eq!(operations.len(), 2);
        match operations.remove(0) {
            Operation::RemoveBeforeAddValue {
                primary_id,
                partition_id,
            } => {
                assert_eq!(primary_id, primary_id2);
                assert_eq!(partition_id, partition_id2);
            }
            _ => panic!("Expected RemoveBeforeAddValue operation"),
        };
        let (primary_id2, partition_id2) = match operations.remove(0) {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update: true,
            } => {
                assert_ne!(primary_id, primary_id1);
                assert_ne!(primary_id, primary_id2);
                assert_ne!(partition_id, partition_id1);
                assert_ne!(partition_id, partition_id2);
                assert_eq!(&vector, &vector_orig);
                (primary_id, partition_id)
            }
            _ => panic!("Expected AddVector operation"),
        };

        // update the second vector - delete by removing the partition key column value
        let mut operations = table
            .upsert(&index_key, pk2.clone(), values(4, 5, None))
            .unwrap();
        assert_eq!(operations.len(), 2);
        match operations.remove(0) {
            Operation::RemoveValue {
                primary_id,
                partition_id,
            } => {
                assert_eq!(primary_id, primary_id2);
                assert_eq!(partition_id, partition_id2);
            }
            _ => panic!("Expected RemoveValue operation"),
        };
        match operations.remove(0) {
            Operation::RemovePartition { partition_id } => {
                assert_eq!(partition_id, partition_id2);
            }
            _ => panic!("Expected RemovePartition operation"),
        };

        // update the second vector - insert by reinserting the partition key column value
        let mut operations = table
            .upsert(&index_key, pk2.clone(), values(4, 6, Some(4)))
            .unwrap();
        assert_eq!(operations.len(), 1);
        let (primary_id2, partition_id2) = match operations.remove(0) {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update: false,
            } => {
                assert_ne!(primary_id, primary_id1);
                assert_ne!(primary_id, primary_id2);
                assert_ne!(partition_id, partition_id1);
                assert_ne!(partition_id, partition_id2);
                assert_eq!(&vector, &vector_orig);
                (primary_id, partition_id)
            }
            _ => panic!("Expected AddVector operation"),
        };

        // update the second vector - change the partition by changing the partition key column
        // value
        let mut operations = table
            .upsert(&index_key, pk2.clone(), values(4, 7, Some(5)))
            .unwrap();
        assert_eq!(operations.len(), 3);
        match operations.remove(0) {
            Operation::RemoveBeforeAddValue {
                primary_id,
                partition_id,
            } => {
                assert_eq!(primary_id, primary_id2);
                assert_eq!(partition_id, partition_id2);
            }
            _ => panic!("Expected RemoveBeforeAddValue operation"),
        };
        match operations.remove(0) {
            Operation::RemovePartition { partition_id } => {
                assert_eq!(partition_id, partition_id2);
            }
            _ => panic!("Expected RemovePartition operation"),
        };
        match operations.remove(0) {
            Operation::AddVector {
                primary_id,
                partition_id,
                vector,
                is_update: true,
            } => {
                assert_ne!(primary_id, primary_id1);
                assert_ne!(primary_id, primary_id2);
                assert_ne!(partition_id, partition_id1);
                assert_ne!(partition_id, partition_id2);
                assert_eq!(&vector, &vector_orig);
                (primary_id, partition_id)
            }
            _ => panic!("Expected AddVector operation"),
        };
    }

    #[test]
    fn split_values_filtering_only_values_vector() {
        let value = Timestamped::new(
            Timestamp::from_millis(1),
            Some(DbIndexedValue::Vector(vec![1.0].into())),
        );
        let values = NonemptyBox::new([value]).unwrap();
        let split = split_values_filtering(values).unwrap();
        assert_eq!(
            split.values,
            Some(SplittingValues::Vector(vec![1.0].into()))
        );
        assert_eq!(split.timestamps.len().get(), 1);
        assert_eq!(
            split.timestamps.first().timestamp(),
            Timestamp::from_millis(1)
        );
        assert!(split.timestamps.first().is_valid());
        assert!(split.filtering.is_empty());
    }

    #[test]
    fn split_values_filtering_only_values_tombstone() {
        let value = Timestamped::new(Timestamp::from_millis(2), None);
        let values = NonemptyBox::new([value]).unwrap();
        let split = split_values_filtering(values).unwrap();
        assert!(split.values.is_none());
        assert_eq!(split.timestamps.len().get(), 1);
        assert_eq!(
            split.timestamps.first().timestamp(),
            Timestamp::from_millis(2)
        );
        assert!(split.timestamps.first().is_tombstone());
        assert!(split.filtering.is_empty());
    }

    #[test]
    fn split_values_filtering_values_and_filtering() {
        let value = Timestamped::new(
            Timestamp::from_millis(3),
            Some(DbIndexedValue::Vector(vec![2.0].into())),
        );
        let filtering = Timestamped::new(
            Timestamp::from_millis(4),
            Some(DbIndexedValue::Filtering(CqlValue::Int(42))),
        );
        let values = NonemptyBox::new([value, filtering]).unwrap();
        let split = split_values_filtering(values).unwrap();
        assert_eq!(
            split.values,
            Some(SplittingValues::Vector(vec![2.0].into()))
        );
        assert_eq!(split.timestamps.len().get(), 1);
        assert_eq!(
            split.timestamps.first().timestamp(),
            Timestamp::from_millis(3)
        );
        assert!(split.timestamps.first().is_valid());
        assert_eq!(split.filtering.len(), 1);
        assert_eq!(
            split.filtering.first().unwrap(),
            &(Timestamp::from_millis(4), Some(CqlValue::Int(42)))
        );
    }

    #[test]
    fn split_values_filtering_errors() {
        // Filtering in the values place is not allowed
        let value = Timestamped::new(
            Timestamp::from_millis(5),
            Some(DbIndexedValue::Filtering(CqlValue::Int(1))),
        );
        let values = NonemptyBox::new([value]).unwrap();
        assert!(split_values_filtering(values).is_err());

        // Vector in the filtering place is not allowed
        let value1 = Timestamped::new(
            Timestamp::from_millis(5),
            Some(DbIndexedValue::Vector(vec![1.0].into())),
        );
        let value2 = Timestamped::new(
            Timestamp::from_millis(5),
            Some(DbIndexedValue::Vector(vec![2.0].into())),
        );
        let values = NonemptyBox::new([value1, value2]).unwrap();
        assert!(split_values_filtering(values).is_err());

        // Document in the filtering place is not allowed
        let value1 = Timestamped::new(
            Timestamp::from_millis(5),
            Some(DbIndexedValue::Document("doc1".to_string())),
        );
        let value2 = Timestamped::new(
            Timestamp::from_millis(5),
            Some(DbIndexedValue::Document("doc2".to_string())),
        );
        let values = NonemptyBox::new([value1, value2]).unwrap();
        assert!(split_values_filtering(values).is_err());
    }

    #[test]
    fn cql_cmp_single_ints() {
        let columns = [("col".into(), Column::PrimaryKey(0.into()))]
            .into_iter()
            .collect();
        let mut primary_keys = ColumnVec::new();
        primary_keys.resize_with(1, || None);
        primary_keys
            .get_mut(PrimaryId::from(0))
            .unwrap()
            .replace([CqlValue::Int(10)].into());

        assert_eq!(
            cql_cmp_single(
                &columns,
                &primary_keys,
                0.into(),
                &"col".into(),
                &CqlValue::Int(15),
            ),
            Some(Ordering::Less)
        );
        assert_eq!(
            cql_cmp_single(
                &columns,
                &primary_keys,
                0.into(),
                &"col".into(),
                &CqlValue::Int(10),
            ),
            Some(Ordering::Equal)
        );
        assert_eq!(
            cql_cmp_single(
                &columns,
                &primary_keys,
                0.into(),
                &"col".into(),
                &CqlValue::Int(5),
            ),
            Some(Ordering::Greater)
        );
        assert_eq!(
            cql_cmp_single(
                &columns,
                &primary_keys,
                1.into(),
                &"col".into(),
                &CqlValue::Int(5),
            ),
            None
        );
        assert_eq!(
            cql_cmp_single(
                &columns,
                &primary_keys,
                0.into(),
                &"col1".into(),
                &CqlValue::Int(5),
            ),
            None
        );
    }

    #[test]
    fn cql_cmp_tuple_ints() {
        let columns = [
            ("col0".into(), Column::PrimaryKey(0.into())),
            ("col1".into(), Column::PrimaryKey(1.into())),
        ]
        .into_iter()
        .collect();
        let mut primary_keys = ColumnVec::new();
        primary_keys.resize_with(1, || None);
        primary_keys
            .get_mut(PrimaryId::from(0))
            .unwrap()
            .replace([CqlValue::Int(10), CqlValue::Int(20)].into());

        assert_eq!(
            cql_cmp_tuple(
                &columns,
                &primary_keys,
                0.into(),
                &["col0".into(), "col1".into()],
                &[CqlValue::Int(10), CqlValue::Int(25)],
            ),
            Some(Ordering::Less)
        );
        assert_eq!(
            cql_cmp_tuple(
                &columns,
                &primary_keys,
                0.into(),
                &["col0".into(), "col1".into()],
                &[CqlValue::Int(10), CqlValue::Int(15)],
            ),
            Some(Ordering::Greater)
        );
        assert_eq!(
            cql_cmp_tuple(
                &columns,
                &primary_keys,
                0.into(),
                &["col0".into(), "col1".into()],
                &[CqlValue::Int(10), CqlValue::Int(20)],
            ),
            Some(Ordering::Equal)
        );
        assert_eq!(
            cql_cmp_tuple(
                &columns,
                &primary_keys,
                1.into(),
                &["col0".into(), "col1".into()],
                &[CqlValue::Int(10), CqlValue::Int(15)],
            ),
            None
        );
        assert_eq!(
            cql_cmp_tuple(
                &columns,
                &primary_keys,
                0.into(),
                &["col0".into(), "col2".into()],
                &[CqlValue::Int(10), CqlValue::Int(15)],
            ),
            None
        );
    }

    #[test]
    fn partition_key_from_restrictions_correctness() {
        let key_columns = vec!["c1".into(), "c2".into()];

        assert_eq!(partition_key_from_restrictions(&key_columns, vec![]), None);
        assert_eq!(
            partition_key_from_restrictions(
                &key_columns,
                vec![
                    Restriction::Eq {
                        lhs: "c1".into(),
                        rhs: CqlValue::Int(1)
                    },
                    Restriction::Eq {
                        lhs: "c4".into(),
                        rhs: CqlValue::Int(1)
                    },
                ]
            ),
            None
        );
        assert_eq!(
            partition_key_from_restrictions(
                &key_columns,
                vec![Restriction::Eq {
                    lhs: "c2".into(),
                    rhs: CqlValue::Int(2)
                },]
            ),
            None,
        );
        assert_eq!(
            partition_key_from_restrictions(
                &key_columns,
                vec![
                    Restriction::Eq {
                        lhs: "c1".into(),
                        rhs: CqlValue::Int(1)
                    },
                    Restriction::Eq {
                        lhs: "c2".into(),
                        rhs: CqlValue::Int(2)
                    },
                ],
            ),
            Some(([CqlValue::Int(1), CqlValue::Int(2)].into(), None))
        );
        assert_eq!(
            partition_key_from_restrictions(
                &key_columns,
                vec![
                    Restriction::Eq {
                        lhs: "c1".into(),
                        rhs: CqlValue::Int(1)
                    },
                    Restriction::Eq {
                        lhs: "c2".into(),
                        rhs: CqlValue::Int(2)
                    },
                    Restriction::Eq {
                        lhs: "c4".into(),
                        rhs: CqlValue::Int(4)
                    },
                ]
            ),
            Some((
                [CqlValue::Int(1), CqlValue::Int(2)].into(),
                Some(vec![Restriction::Eq {
                    lhs: "c4".into(),
                    rhs: CqlValue::Int(4)
                }]),
            ))
        );
    }
}
