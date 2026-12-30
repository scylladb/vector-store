/*
 * Copyright 2025-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::ColumnName;
use crate::Config;
use crate::Dimensions;
use crate::Distance;
use crate::Filter;
use crate::IndexKey;
use crate::Limit;
use crate::Quantization;
use crate::SpaceType;
use crate::Vector;
use crate::VsIndexFactory;
use crate::db_index::DbIndex;
use crate::memory::Allocate;
use crate::memory::Memory;
use crate::memory::MemoryExt;
use crate::perf;
use crate::shipping_label::ShippingLabel;
use crate::table::IndexId;
use crate::table::PartitionId;
use crate::table::PrimaryId;
use crate::table::Table;
use crate::table::TableSearch;
use crate::vs_index;
use crate::vs_index::Message;
use crate::vs_index::VsIndexModify;
use crate::vs_index::VsIndexSearch;
use crate::vs_index::actor::AnnR;
use crate::vs_index::actor::empty_column_values;
use crate::vs_index::factory::VsIndexConfiguration;
use crate::vs_index::validator;
use crate::worker::Worker;
use crate::worker::WorkerExt;
use anyhow::anyhow;
use anyhow::bail;
use scylla::value::CqlValue;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::RwLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tracing::Instrument;
use tracing::debug;
use tracing::error;
use tracing::error_span;
use tracing::info;
use tracing::trace;
use tracing::warn;
use usearch::IndexOptions;
use usearch::MetricKind;
use usearch::ScalarKind;
use usearch::b1x8;

pub struct UsearchIndexFactory {
    worker: async_channel::Sender<Worker>,
    memory: mpsc::Sender<Memory>,
    mode: Mode,
}

impl VsIndexFactory for UsearchIndexFactory {
    fn create_index(
        &self,
        index: VsIndexConfiguration,
        table: Arc<RwLock<Table>>,
        _db_index: mpsc::Sender<DbIndex>,
    ) -> anyhow::Result<(mpsc::Sender<VsIndexModify>, mpsc::Sender<VsIndexSearch>)> {
        match &self.mode {
            Mode::Usearch => {
                let options = IndexOptions {
                    dimensions: index.dimensions.0.get(),
                    connectivity: index.connectivity.0,
                    expansion_add: index.expansion_add.0,
                    expansion_search: index.expansion_search.0,
                    metric: metric_kind(index.quantization, index.space_type)?,
                    quantization: index.quantization.into(),
                    ..Default::default()
                };
                let threads = perf::num_workers().into();
                new(
                    move || Ok(Arc::new(ThreadedUsearchIndex::new(options, threads)?)),
                    index.key,
                    index.dimensions,
                    table,
                    self.worker.clone(),
                    self.memory.clone(),
                )
            }
            Mode::Simulator { config, config_rx } => new(
                {
                    let config = Arc::clone(config);
                    let index_key = index.key.clone();
                    let config_rx = config_rx.clone();
                    move || Ok(Simulator::new(config.clone(), config_rx.clone(), index_key))
                },
                index.key,
                index.dimensions,
                table,
                self.worker.clone(),
                self.memory.clone(),
            ),
        }
    }

    fn index_engine_version(&self) -> String {
        match self.mode {
            Mode::Usearch => format!("usearch-{}", usearch::version()),
            Mode::Simulator { .. } => "usearch-simulator".to_string(),
        }
    }
}

pub fn new_usearch(
    mut config_rx: watch::Receiver<Arc<Config>>,
    worker: async_channel::Sender<Worker>,
    memory: mpsc::Sender<Memory>,
) -> anyhow::Result<UsearchIndexFactory> {
    let config = config_rx.borrow_and_update().clone();
    Ok(UsearchIndexFactory {
        worker,
        memory,
        mode: if config.usearch_simulator.is_none() {
            Mode::Usearch
        } else {
            Mode::Simulator { config, config_rx }
        },
    })
}

enum Mode {
    Usearch,
    Simulator {
        config: Arc<Config>,
        config_rx: watch::Receiver<Arc<Config>>,
    },
}

trait UsearchIndex {
    fn reserve(&self, size: usize) -> anyhow::Result<()>;
    fn capacity(&self) -> usize;
    fn add(&self, primary_id: PrimaryId, vector: &Vector) -> anyhow::Result<()>;
    fn remove(&self, primary_id: PrimaryId) -> anyhow::Result<bool>;
    fn search(
        &self,
        vector: &Vector,
        limit: Limit,
    ) -> anyhow::Result<impl Iterator<Item = anyhow::Result<(PrimaryId, Distance)>>>;
    fn filtered_search(
        &self,
        vector: &Vector,
        limit: Limit,
        filter: impl Fn(PrimaryId) -> bool,
    ) -> anyhow::Result<impl Iterator<Item = anyhow::Result<(PrimaryId, Distance)>>>;

    /// Reconstruct the vector stored for primary_id, or None if the index
    /// holds none. The result is the vector in this index's own quantization,
    /// which is what a search over it compares against - not necessarily the
    /// vector that was added.
    fn get_vector(&self, primary_id: PrimaryId) -> anyhow::Result<Option<Vec<f32>>>;

    fn stop(&self);
}

struct ThreadedUsearchIndex {
    inner: usearch::Index,
    threads: usize,
    quantization: usearch::ScalarKind,
    space_type: usearch::MetricKind,
}

/// Logs the SIMD kernel an index computes distances with once per (quantization, metric) pair in
/// the process: Vector Store's own cosine kernel when `cosine_kernels::install` set one (e.g.
/// "sve2"), otherwise the one usearch picked from numkong (e.g. "neon", "sve", "haswell",
/// "serial"). The choice depends on the build, the CPU and those two options, and a local index
/// with many partitions must not repeat the line.
fn log_hardware_acceleration(
    index: &usearch::Index,
    options: &IndexOptions,
    cosine_kernel: Option<&str>,
) {
    static LOGGED: Mutex<Vec<(usearch::ScalarKind, usearch::MetricKind)>> = Mutex::new(Vec::new());
    let key = (options.quantization, options.metric);
    let mut logged = LOGGED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !logged.contains(&key) {
        logged.push(key);
        let kernel = match cosine_kernel {
            Some(kernel) => format!("{kernel}, Vector Store's cosine kernel"),
            None => index.hardware_acceleration(),
        };
        info!(
            "usearch hardware acceleration: {kernel} ({:?} {:?})",
            options.quantization, options.metric
        );
    }
}

impl ThreadedUsearchIndex {
    fn new(options: IndexOptions, threads: usize) -> anyhow::Result<Self> {
        let mut inner = usearch::Index::new(&options)?;
        // Replaces numkong's cosine kernel of an f32 or f16 index with Vector Store's, which
        // accumulates in f32: see crates/cosine-kernels.
        let cosine_kernel = cosine_kernels::install(&mut inner);
        log_hardware_acceleration(&inner, &options, cosine_kernel);
        Ok(Self {
            inner,
            threads,
            quantization: options.quantization,
            space_type: options.metric,
        })
    }
}

impl UsearchIndex for ThreadedUsearchIndex {
    fn reserve(&self, size: usize) -> anyhow::Result<()> {
        Ok(self
            .inner
            .reserve_capacity_and_threads(size, self.threads)?)
    }

    fn capacity(&self) -> usize {
        self.inner.capacity()
    }

    fn add(&self, primary_id: PrimaryId, vector: &Vector) -> anyhow::Result<()> {
        if self.quantization == ScalarKind::B1 {
            let vector = f32_to_b1x8(vector.as_slice());
            return Ok(self.inner.add(primary_id.into(), &vector)?);
        }
        Ok(self.inner.add(primary_id.into(), vector.as_slice())?)
    }

    fn remove(&self, primary_id: PrimaryId) -> anyhow::Result<bool> {
        Ok(self.inner.remove(primary_id.into())? != 0)
    }

    fn get_vector(&self, primary_id: PrimaryId) -> anyhow::Result<Option<Vec<f32>>> {
        let mut buffer = vec![0f32; self.inner.dimensions()];
        if self.inner.get(primary_id.into(), &mut buffer)? == 0 {
            return Ok(None);
        }
        Ok(Some(buffer))
    }

    fn search(
        &self,
        vector: &Vector,
        limit: Limit,
    ) -> anyhow::Result<impl Iterator<Item = anyhow::Result<(PrimaryId, Distance)>>> {
        let matches = if self.quantization == ScalarKind::B1 {
            let vector = f32_to_b1x8(vector.as_slice());
            self.inner.search(&vector, limit.0.get())?
        } else {
            self.inner.search(vector.as_slice(), limit.0.get())?
        };
        Ok(matches
            .keys
            .into_iter()
            .zip(matches.distances)
            .map(|(primary_id, distance)| {
                Distance::try_from((distance, self.space_type.try_into()?, vector.dim()))
                    .map(|dist| (primary_id.into(), dist))
            }))
    }

    fn filtered_search(
        &self,
        vector: &Vector,
        limit: Limit,
        filter: impl Fn(PrimaryId) -> bool,
    ) -> anyhow::Result<impl Iterator<Item = anyhow::Result<(PrimaryId, Distance)>>> {
        let matches = if self.quantization == ScalarKind::B1 {
            let vector = f32_to_b1x8(vector.as_slice());
            self.inner
                .filtered_search(&vector, limit.0.get(), |row_id| filter(row_id.into()))?
        } else {
            self.inner
                .filtered_search(vector.as_slice(), limit.0.get(), |row_id| {
                    filter(row_id.into())
                })?
        };
        Ok(matches
            .keys
            .into_iter()
            .zip(matches.distances)
            .map(|(primary_id, distance)| {
                Distance::try_from((distance, self.space_type.try_into()?, vector.dim()))
                    .map(|dist| (primary_id.into(), dist))
            }))
    }

    fn stop(&self) {}
}

struct Simulator {
    config: Arc<Config>,
    search: Duration,
    add_remove: Duration,
    reserve: Duration,
    keys: RwLock<BTreeSet<PrimaryId>>,
    capacity: AtomicUsize,
    notify: Arc<Notify>,
    failed_attempts_period: usize,
    adds: AtomicUsize,
    removes: AtomicUsize,
}

impl Simulator {
    const SEARCH_IDX: usize = 0;
    const ADD_REMOVE_IDX: usize = 1;
    const RESERVE_IDX: usize = 2;
    const FAILED_ATTEMPTS_PERIOD_IDX: usize = 3;

    fn new(
        config: Arc<Config>,
        mut config_rx: watch::Receiver<Arc<Config>>,
        key: IndexKey,
    ) -> Arc<RwLock<Self>> {
        let mut sim = Self {
            config: Arc::new(Config::default()),
            search: Duration::ZERO,
            add_remove: Duration::ZERO,
            reserve: Duration::ZERO,
            keys: RwLock::new(BTreeSet::new()),
            capacity: AtomicUsize::new(0),
            notify: Arc::new(Notify::new()),
            failed_attempts_period: 0,
            adds: AtomicUsize::new(0),
            removes: AtomicUsize::new(0),
        };
        sim.update(config);
        let notify = Arc::clone(&sim.notify);
        let sim = Arc::new(RwLock::new(sim));

        tokio::spawn(
            {
                let sim = Arc::clone(&sim);
                async move {
                    loop {
                        tokio::select! {
                            _ = config_rx.changed() => {
                                let config = config_rx.borrow_and_update().clone();
                                sim.write().unwrap().update(config);
                            }
                            _ = notify.notified() => {
                                break;
                            }
                        }
                    }
                }
            }
            .instrument(error_span!("simulator", "{}", key)),
        );

        sim
    }

    fn update(&mut self, config: Arc<Config>) {
        if self.config.usearch_simulator == config.usearch_simulator {
            return;
        }
        self.search = *config
            .usearch_simulator
            .as_ref()
            .and_then(|vec| vec.get(Self::SEARCH_IDX))
            .unwrap_or(&Duration::ZERO);
        self.add_remove = *config
            .usearch_simulator
            .as_ref()
            .and_then(|vec| vec.get(Self::ADD_REMOVE_IDX))
            .unwrap_or(&Duration::ZERO);
        self.reserve = *config
            .usearch_simulator
            .as_ref()
            .and_then(|vec| vec.get(Self::RESERVE_IDX))
            .unwrap_or(&Duration::ZERO);
        self.failed_attempts_period = config
            .usearch_simulator
            .as_ref()
            .and_then(|vec| vec.get(Self::FAILED_ATTEMPTS_PERIOD_IDX))
            .unwrap_or(&Duration::ZERO)
            .as_secs() as usize;
        info!(
            "usearch simulator config updated: search = {:?}, add_remove = {:?}, reserve = {:?}",
            self.search, self.add_remove, self.reserve
        );
        self.config = config;
    }

    fn wait(&self, start: Instant, duration: Duration) {
        while start.elapsed() < duration {}
    }

    fn wait_reserve(&self, start: Instant) {
        self.wait(start, self.reserve);
    }

    fn wait_add_remove(&self, start: Instant) {
        self.wait(start, self.add_remove);
    }

    fn wait_search(&self, start: Instant) {
        self.wait(start, self.search);
    }
}

impl UsearchIndex for RwLock<Simulator> {
    #[hotpath::measure]
    fn reserve(&self, size: usize) -> anyhow::Result<()> {
        let start = Instant::now();

        // we need simulate write lock similar to real usearch index
        #[allow(clippy::readonly_write_lock)]
        let sim = self.write().unwrap();
        {
            sim.capacity.store(size, Ordering::Relaxed);
        }

        sim.wait_reserve(start);
        Ok(())
    }

    #[hotpath::measure]
    fn capacity(&self) -> usize {
        self.read().unwrap().capacity.load(Ordering::Relaxed)
    }

    #[hotpath::measure]
    fn add(&self, row_id: PrimaryId, _: &Vector) -> anyhow::Result<()> {
        let start = Instant::now();

        let sim = self.read().unwrap();

        if sim.failed_attempts_period != 0 {
            let adds = sim.adds.fetch_add(1, Ordering::Relaxed);
            if adds.is_multiple_of(sim.failed_attempts_period) {
                sim.wait_add_remove(start);
                bail!("simulated add fail");
            }
        }

        sim.keys.write().unwrap().insert(row_id);

        sim.wait_add_remove(start);

        Ok(())
    }

    #[hotpath::measure]
    fn remove(&self, row_id: PrimaryId) -> anyhow::Result<bool> {
        let start = Instant::now();

        let sim = self.read().unwrap();

        if sim.failed_attempts_period != 0 {
            let removes = sim.removes.fetch_add(1, Ordering::Relaxed);
            if removes.is_multiple_of(sim.failed_attempts_period) {
                sim.wait_add_remove(start);
                bail!("simulated remove fail");
            }
        }

        let removed = sim.keys.write().unwrap().remove(&row_id);

        sim.wait_add_remove(start);
        Ok(removed)
    }

    fn get_vector(&self, _primary_id: PrimaryId) -> anyhow::Result<Option<Vec<f32>>> {
        // The simulator only tracks keys, not the vectors themselves.
        Ok(None)
    }

    #[hotpath::measure]
    fn search(
        &self,
        _: &Vector,
        limit: Limit,
    ) -> anyhow::Result<impl Iterator<Item = anyhow::Result<(PrimaryId, Distance)>>> {
        let start = Instant::now();

        let sim = self.read().unwrap();
        let keys = {
            let len = sim.keys.read().unwrap().len();
            if len == 0 {
                Vec::new()
            } else {
                sim.keys
                    .read()
                    .unwrap()
                    .iter()
                    .take(limit.0.get())
                    .cloned()
                    .collect()
            }
        };

        sim.wait_search(start);
        let distance = Distance::new_euclidean(0.0)?;
        Ok(keys.into_iter().map(move |row_id| Ok((row_id, distance))))
    }

    #[hotpath::measure]
    fn filtered_search(
        &self,
        vector: &Vector,
        limit: Limit,
        _filter: impl Fn(PrimaryId) -> bool,
    ) -> anyhow::Result<impl Iterator<Item = anyhow::Result<(PrimaryId, Distance)>>> {
        self.search(vector, limit)
    }

    #[hotpath::measure]
    fn stop(&self) {
        self.read().unwrap().notify.notify_one();
    }
}

// Initial and incremental number for the index vectors reservation.
// The value was taken for initial benchmarks (size similar to benchmark size)
const RESERVE_INCREMENT_GLOBAL: usize = 1000000;
const RESERVE_INCREMENT_LOCAL: usize = 1000;

struct MetricConfig {
    quantization: Quantization,
    space_type: SpaceType,
}

fn metric_kind(quantization: Quantization, space_type: SpaceType) -> anyhow::Result<MetricKind> {
    // Usearch requires a binary metric (e.g., Hamming, Jaccard) for B1 quantization.
    // Using a non-binary metric would cause a panic during index creation.
    // Since we don't currently support selecting a specific binary space type,
    // we default to Hamming for B1 quantization.
    if quantization == Quantization::B1 {
        return Ok(MetricKind::Hamming);
    }

    MetricConfig {
        quantization,
        space_type,
    }
    .try_into()
}

impl TryFrom<MetricConfig> for MetricKind {
    type Error = anyhow::Error;

    fn try_from(config: MetricConfig) -> Result<Self, Self::Error> {
        if config.quantization == Quantization::B1 {
            return match config.space_type {
                SpaceType::Hamming => Ok(MetricKind::Hamming),
                _ => anyhow::bail!(
                    "B1 quantization requires binary space type. Unsupported space type: {:?}",
                    config.space_type
                ),
            };
        }

        match config.space_type {
            SpaceType::Cosine => Ok(MetricKind::Cos),
            SpaceType::Euclidean => Ok(MetricKind::L2sq),
            SpaceType::DotProduct => Ok(MetricKind::IP),
            SpaceType::Hamming => anyhow::bail!("Binary space type requires B1 quantization."),
        }
    }
}

impl TryFrom<MetricKind> for SpaceType {
    type Error = anyhow::Error;

    fn try_from(metric_kind: MetricKind) -> Result<Self, Self::Error> {
        match metric_kind {
            MetricKind::Cos => Ok(SpaceType::Cosine),
            MetricKind::L2sq => Ok(SpaceType::Euclidean),
            MetricKind::IP => Ok(SpaceType::DotProduct),
            MetricKind::Hamming => Ok(SpaceType::Hamming),
            _ => anyhow::bail!("Unsupported MetricKind for SpaceType: {:?}", metric_kind),
        }
    }
}

impl From<Quantization> for ScalarKind {
    fn from(quantization: Quantization) -> Self {
        match quantization {
            Quantization::F32 => ScalarKind::F32,
            Quantization::F16 => ScalarKind::F16,
            Quantization::BF16 => ScalarKind::BF16,
            Quantization::I8 => ScalarKind::I8,
            Quantization::B1 => ScalarKind::B1,
        }
    }
}

mod operation {
    use super::Message;
    use super::VsIndexModify;
    use super::VsIndexSearch;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use tokio::sync::Notify;

    #[derive(Clone, Copy, PartialEq)]
    enum Mode {
        Reserve,
        Insert,
        Remove,
        Search,
    }

    impl From<&Message> for Mode {
        fn from(msg: &Message) -> Self {
            match msg {
                Message::Modify(VsIndexModify::AddVector { .. }) => Mode::Insert,
                Message::Modify(VsIndexModify::RemoveVector { .. }) => Mode::Remove,
                Message::Modify(VsIndexModify::RemovePartition { .. }) => todo!(),
                Message::Search(VsIndexSearch::Ann { .. })
                | Message::Search(VsIndexSearch::FilteredAnn { .. }) => Mode::Search,
                Message::Modify(VsIndexModify::MutationsInFlow { .. })
                | Message::Search(VsIndexSearch::Count { .. }) => unreachable!(),
            }
        }
    }

    impl Mode {
        fn is_exclusive(&self) -> bool {
            match self {
                Mode::Insert | Mode::Search => false,
                // Remove and reserve are not safe to run concurrently with other operations.
                // Therefore, we perform both exclusively.
                // See: https://github.com/unum-cloud/USearch/issues/697.
                Mode::Reserve | Mode::Remove => true,
            }
        }
    }

    pub(super) struct Permit {
        notify: Arc<Notify>,
        counter: Arc<AtomicUsize>,
    }

    impl Drop for Permit {
        fn drop(&mut self) {
            let previous = self.counter.fetch_sub(1, Ordering::Relaxed);
            if previous == 1 {
                self.notify.notify_one();
            }
        }
    }

    pub(super) struct Operation {
        mode: Mode,
        notify: Arc<Notify>,
        counter: Arc<AtomicUsize>,
    }

    impl Operation {
        pub(super) fn new() -> Self {
            Self {
                mode: Mode::Insert,
                notify: Arc::new(Notify::new()),
                counter: Arc::new(AtomicUsize::new(0)),
            }
        }

        /// Wait until it will be possible to spawn operation.
        ///
        /// The function must be called before spawning operation tasks as it blocks
        /// until only requested family of operations is in progress.
        async fn permit(&mut self, mode: Mode) -> Permit {
            while self.mode != mode {
                if self.counter.load(Ordering::Relaxed) == 0 {
                    // it is safe to switch to the operation because there are no spawned tasks
                    // and self.counter won't be changed
                    self.mode = mode;
                    break;
                }
                self.notify.notified().await;
            }

            if mode.is_exclusive() {
                while self.counter.load(Ordering::Relaxed) != 0 {
                    self.notify.notified().await;
                }
            }

            self.counter.fetch_add(1, Ordering::Relaxed);
            Permit {
                notify: Arc::clone(&self.notify),
                counter: Arc::clone(&self.counter),
            }
        }

        #[hotpath::measure]
        pub(super) async fn permit_for_message(&mut self, msg: &Message) -> Permit {
            self.permit(msg.into()).await
        }

        #[hotpath::measure]
        pub(super) async fn permit_for_reserve(&mut self) -> Permit {
            self.permit(Mode::Reserve).await
        }
    }
}

/// How much room a partition keeps free ahead of the vectors it already holds.
///
/// `needs_more_capacity` runs in the index actor, but `size` is bumped by a worker
/// only once an add has finished. In between, an add is either waiting on the
/// worker channel (`channel_size` slots) or running on a worker (`num_workers` of
/// them), so that many adds can be missing from `size` when the check runs. The
/// `+ 1` is the add the check is about to let through.
///
/// Reserving before fewer than that many slots are left keeps every dispatched add
/// inside the reservation. usearch rejects an insert past `capacity` with "Reserve
/// capacity ahead of insertions!" and `add` can then only drop the vector with a
/// warning, so the threshold has to cover the worst case, not the common one.
///
/// Takes the runtime shape as arguments so that a test can pin it instead of
/// picking up whatever runtime it happens to be spawned on.
fn free_threshold(channel_size: usize, num_workers: usize) -> usize {
    channel_size + num_workers + 1
}

struct PartitionState<I: UsearchIndex + Send + Sync + 'static> {
    partition_id: PartitionId,
    size: Arc<AtomicUsize>,
    capacity: Arc<AtomicUsize>,
    capacity_increment: usize,
    free_threshold: usize,
    idx: Arc<I>,
}

impl<I> PartitionState<I>
where
    I: UsearchIndex + Send + Sync + 'static,
{
    fn new(partition_id: PartitionId, idx: Arc<I>) -> Self {
        let capacity_increment = if partition_id.index_id().is_global() {
            RESERVE_INCREMENT_GLOBAL
        } else {
            RESERVE_INCREMENT_LOCAL
        };
        Self {
            partition_id,
            size: Arc::new(AtomicUsize::new(0)),
            capacity: Arc::new(AtomicUsize::new(0)),
            capacity_increment,
            free_threshold: free_threshold(perf::channel_size().into(), perf::num_workers().into()),
            idx,
        }
    }

    fn needs_more_capacity(&self) -> Option<usize> {
        let capacity = self.capacity.load(Ordering::Relaxed);
        let size = self.size.load(Ordering::Relaxed);
        // `saturating_sub` so that an overshoot degrades into "reserve now" instead
        // of wrapping to `usize::MAX` and never reserving again: release builds do
        // not check overflow, so a bare subtraction turned one lost vector into a
        // partition that failed every later add.
        let free_space = capacity.saturating_sub(size);

        if free_space < self.free_threshold {
            Some(capacity + self.capacity_increment)
        } else {
            None
        }
    }

    fn stop(&self) {
        self.idx.stop();
    }
}

struct IndexState {
    dimensions: Dimensions,
    size: Arc<AtomicUsize>,
    operation: operation::Operation,
}

impl IndexState {
    fn new(dimensions: Dimensions) -> Self {
        Self {
            dimensions,
            size: Arc::new(AtomicUsize::new(0)),
            operation: operation::Operation::new(),
        }
    }
}

fn new<I: UsearchIndex + Send + Sync + 'static>(
    index_fn: impl FnOnce() -> anyhow::Result<Arc<I>> + Clone + Send + Sync + 'static,
    index_key: IndexKey,
    dimensions: Dimensions,
    table: Arc<RwLock<impl TableSearch + Send + Sync + 'static>>,
    worker: async_channel::Sender<Worker>,
    memory: mpsc::Sender<Memory>,
) -> anyhow::Result<(mpsc::Sender<VsIndexModify>, mpsc::Sender<VsIndexSearch>)> {
    let (tx_modify, mut rx_modify) = mpsc::channel(perf::channel_size().into());
    let (tx_search, mut rx_search) = mpsc::channel(perf::channel_size().into());

    tokio::spawn(perf::hotpath_async(
        {
            let index_key = index_key.clone();
            async move {
                debug!("starting");
                let mut states = BTreeMap::new();
                let mut partitions = BTreeMap::new();

                let mut allocate_prev = Allocate::Can;
                let allocate_rx = memory.subscribe_allocate().await;

                while let Some(msg) = vs_index::recv(&mut rx_search, &mut rx_modify).await {
                    if !check_memory_allocation(&msg, &allocate_rx, &mut allocate_prev, &index_key)
                    {
                        continue;
                    }
                    let Some((state, partition, msg)) = preprocess(
                        index_fn.clone(),
                        &mut states,
                        &mut partitions,
                        table.as_ref(),
                        dimensions,
                        msg,
                    ) else {
                        continue;
                    };

                    dispatch_task(state, partition, &table, &worker, msg).await;
                    hotpath::val!("usearch-rx").set(&(rx_modify.len(), rx_search.len()));
                }

                partitions
                    .into_values()
                    .for_each(|partition| partition.stop());

                debug!("finished");
            }
        }
        .instrument(error_span!("usearch", "{index_key}")),
    ));

    Ok((tx_modify, tx_search))
}

#[hotpath::measure]
fn preprocess<'a, I, T>(
    index_fn: impl FnOnce() -> anyhow::Result<Arc<I>>,
    states: &'a mut BTreeMap<IndexId, IndexState>,
    partitions: &mut BTreeMap<PartitionId, Arc<PartitionState<I>>>,
    table: &RwLock<T>,
    dimensions: Dimensions,
    msg: Message,
) -> Option<(&'a mut IndexState, Arc<PartitionState<I>>, Message)>
where
    I: UsearchIndex + Send + Sync + 'static,
    T: TableSearch + Send + Sync + 'static,
{
    match msg {
        Message::Modify(VsIndexModify::MutationsInFlow { tx }) => {
            _ = tx.send(Ok(perf::rows_in_flow()));
            None
        }

        Message::Modify(VsIndexModify::AddVector { partition_id, .. }) => {
            let index_id = partition_id.index_id();
            if let Some(partition) = partitions.get(&partition_id) {
                let Some(state) = states.get_mut(&index_id) else {
                    error!("index state not found for index {index_id:?}");
                    return None;
                };
                return Some((state, Arc::clone(partition), msg));
            }
            let partition = Arc::new(PartitionState::new(
                partition_id,
                index_fn()
                    .inspect_err(|err| {
                        error!("failed to create index for partition {partition_id:?}: {err}")
                    })
                    .ok()?,
            ));
            let state = states
                .entry(index_id)
                .or_insert_with(|| IndexState::new(dimensions));
            partitions.insert(partition_id, Arc::clone(&partition));
            Some((state, partition, msg))
        }

        Message::Search(VsIndexSearch::Ann {
            index_key,
            embedding,
            limit,
            return_columns,
            tx,
        }) => {
            let Some((partition_id, _)) = table.read().unwrap().partition_id(&index_key, None)
            else {
                warn!("partition id not found for index key {index_key:?} during ann");
                _ = tx.send(Ok((vec![], vec![], empty_column_values(&return_columns))));
                return None;
            };
            let index_id = partition_id.index_id();
            let Some((state, partition)) = states
                .get_mut(&index_id)
                .zip(partitions.get(&partition_id))
                .map(|(state, partition)| (state, Arc::clone(partition)))
            else {
                warn!("state or partition not found for index key {index_key:?} during ann");
                _ = tx.send(Ok((vec![], vec![], empty_column_values(&return_columns))));
                return None;
            };
            Some((
                state,
                partition,
                Message::Search(VsIndexSearch::Ann {
                    embedding,
                    limit,
                    return_columns,
                    tx,
                    index_key,
                }),
            ))
        }

        Message::Search(VsIndexSearch::FilteredAnn {
            index_key,
            embedding,
            filter,
            limit,
            return_columns,
            tx,
        }) => {
            let Some((partition_id, restrictions)) = table
                .read()
                .unwrap()
                .partition_id(&index_key, Some(filter.restrictions))
            else {
                debug!("partition id not found for index key {index_key:?} during filtered ann");
                _ = tx.send(Ok((vec![], vec![], empty_column_values(&return_columns))));
                return None;
            };
            let index_id = partition_id.index_id();
            let Some((state, partition)) = states
                .get_mut(&index_id)
                .zip(partitions.get(&partition_id))
                .map(|(state, partition)| (state, Arc::clone(partition)))
            else {
                debug!(
                    "state or partition not found for index key {index_key:?} \
                        during filtered ann"
                );
                _ = tx.send(Ok((vec![], vec![], empty_column_values(&return_columns))));
                return None;
            };
            let msg = if let Some(restrictions) = restrictions {
                VsIndexSearch::FilteredAnn {
                    embedding,
                    limit,
                    filter: Filter {
                        restrictions,
                        allow_filtering: filter.allow_filtering,
                    },
                    return_columns,
                    tx,
                    index_key,
                }
            } else {
                VsIndexSearch::Ann {
                    embedding,
                    limit,
                    return_columns,
                    tx,
                    index_key,
                }
            };
            Some((state, partition, Message::Search(msg)))
        }

        Message::Search(VsIndexSearch::Count { index_key, tx }) => {
            let Some(index_id) = table.read().unwrap().index_id(&index_key) else {
                let err = anyhow!("index id not found for index key {index_key:?}");
                warn!("index count: {err}");
                _ = tx.send(Err(err));
                return None;
            };
            _ = tx.send(Ok(states
                .get_mut(&index_id)
                .map(|state| state.size.load(Ordering::Relaxed))
                .unwrap_or(0)));
            None
        }

        Message::Modify(VsIndexModify::RemoveVector { partition_id, .. }) => {
            let index_id = partition_id.index_id();
            let state_partition = states.get_mut(&index_id).zip(partitions.get(&partition_id));
            if let Some((state, partition)) = state_partition {
                Some((state, Arc::clone(partition), msg))
            } else {
                let Message::Modify(VsIndexModify::RemoveVector { shipping_label, .. }) = msg
                else {
                    unreachable!();
                };
                shipping_label.commit();
                None
            }
        }

        Message::Modify(VsIndexModify::RemovePartition { partition_id }) => {
            if let Some(idx) = partitions.remove(&partition_id) {
                idx.stop();
            };
            None
        }
    }
}

#[hotpath::measure]
async fn dispatch_task<I, T>(
    state: &mut IndexState,
    partition: Arc<PartitionState<I>>,
    table: &Arc<RwLock<T>>,
    worker: &async_channel::Sender<Worker>,
    msg: Message,
) where
    I: UsearchIndex + Send + Sync + 'static,
    T: TableSearch + Send + Sync + 'static,
{
    if let Message::Modify(VsIndexModify::AddVector { .. }) = &msg
        && partition.needs_more_capacity().is_some()
    {
        let operation_permit = state.operation.permit_for_reserve().await;
        if let Some(capacity) = partition.needs_more_capacity() {
            let partiton = Arc::clone(&partition);
            worker
                .spawn_blocking(move || {
                    reserve(&partiton, capacity);
                    drop(operation_permit);
                })
                .await;
        }
    }

    let operation_permit = state.operation.permit_for_message(&msg).await;

    let table = Arc::clone(table);
    let dimensions = state.dimensions;
    let size = Arc::clone(&state.size);
    worker
        .spawn_non_blocking(move || {
            process(&partition, table, dimensions, size, msg);
            drop(operation_permit);
        })
        .await;
}

#[hotpath::measure]
fn process<I, T>(
    partition: &PartitionState<I>,
    table: Arc<RwLock<T>>,
    dimensions: Dimensions,
    size: Arc<AtomicUsize>,
    msg: Message,
) where
    I: UsearchIndex + Send + Sync + 'static,
    T: TableSearch + Send + Sync + 'static,
{
    match msg {
        Message::Modify(VsIndexModify::AddVector {
            primary_id,
            embedding,
            shipping_label,
            ..
        }) => match validator::embedding_dimensions(&embedding, dimensions) {
            Ok(()) => add(partition, primary_id, &embedding, &size, shipping_label),
            Err(err) => {
                warn!("process: unable to add vector: {err}");
                shipping_label.commit();
            }
        },

        Message::Search(VsIndexSearch::Ann {
            embedding,
            limit,
            return_columns,
            tx,
            ..
        }) => {
            if let Some(tx) = validate_dimensions(tx, &embedding, dimensions) {
                ann(partition, tx, &table, embedding, limit, return_columns);
            }
        }

        Message::Search(VsIndexSearch::FilteredAnn {
            embedding,
            limit,
            filter,
            return_columns,
            tx,
            ..
        }) => {
            if let Some(tx) = validate_dimensions(tx, &embedding, dimensions) {
                filtered_ann(
                    partition,
                    tx,
                    &table,
                    embedding,
                    filter,
                    limit,
                    return_columns,
                );
            }
        }

        Message::Search(VsIndexSearch::Count { .. }) => unreachable!(),

        Message::Modify(VsIndexModify::RemoveVector {
            primary_id,
            shipping_label,
            ..
        }) => remove(partition, primary_id, &size, shipping_label),

        Message::Modify(VsIndexModify::MutationsInFlow { .. })
        | Message::Modify(VsIndexModify::RemovePartition { .. }) => unreachable!(),
    }
}

#[hotpath::measure]
fn reserve<I>(partition: &PartitionState<I>, capacity: usize)
where
    I: UsearchIndex + Send + Sync + 'static,
{
    let result = partition.idx.reserve(capacity);
    if let Err(err) = &result {
        error!("unable to reserve index capacity for {capacity} in usearch: {err}");
    } else {
        let actual_capacity = partition.idx.capacity();
        debug!("reserve: reserved index capacity for {actual_capacity}");
        partition.capacity.store(actual_capacity, Ordering::Relaxed);
    }
}

#[hotpath::measure]
fn add<I>(
    partition: &PartitionState<I>,
    primary_id: PrimaryId,
    embedding: &Vector,
    size: &AtomicUsize,
    shipping_label: ShippingLabel,
) where
    I: UsearchIndex + Send + Sync + 'static,
{
    if let Err(err) = partition.idx.add(primary_id, embedding) {
        warn!("add: unable to add embedding: {err}");
    } else {
        partition.size.fetch_add(1, Ordering::Relaxed);
        size.fetch_add(1, Ordering::Relaxed);
        shipping_label.commit();
    }
}

#[hotpath::measure]
fn remove<I>(
    partition: &PartitionState<I>,
    row_id: PrimaryId,
    size: &AtomicUsize,
    shipping_label: ShippingLabel,
) where
    I: UsearchIndex + Send + Sync + 'static,
{
    match partition.idx.remove(row_id) {
        Err(err) => warn!("remove: unable to remove embeddings: {err}"),
        Ok(false) => shipping_label.commit(),
        Ok(true) => {
            size.fetch_sub(1, Ordering::Relaxed);
            partition.size.fetch_sub(1, Ordering::Relaxed);
            shipping_label.commit();
        }
    }
}

#[hotpath::measure]
fn validate_dimensions(
    tx_ann: oneshot::Sender<AnnR>,
    embedding: &Vector,
    dimensions: Dimensions,
) -> Option<oneshot::Sender<AnnR>> {
    if let Err(err) = validator::embedding_dimensions(embedding, dimensions) {
        tx_ann
            .send(Err(err))
            .unwrap_or_else(|_| trace!("validate_dimensions: unable to send response"));
        None
    } else {
        Some(tx_ann)
    }
}

/// The value to report for a request which asked for the index's own target
/// column: the vector reconstructed from the index (see
/// UsearchIndex::get_vector).
fn reconstruct_target_vector<I>(
    partition: &PartitionState<I>,
    primary_id: PrimaryId,
) -> anyhow::Result<Option<CqlValue>>
where
    I: UsearchIndex + Send + Sync + 'static,
{
    let vector = partition.idx.get_vector(primary_id).map_err(|err| {
        anyhow!("ann: unable to reconstruct the vector for {primary_id:?}: {err}")
    })?;
    Ok(vector.map(|vector| CqlValue::Vector(vector.into_iter().map(CqlValue::Float).collect())))
}

/// Turn the matches of a search into an ANN response: the primary keys of the
/// rows found, their distances, and the values of the requested columns.
fn collect_results<I>(
    partition: &PartitionState<I>,
    table: &RwLock<impl TableSearch>,
    return_columns: &[ColumnName],
    matches: impl Iterator<Item = anyhow::Result<(PrimaryId, Distance)>>,
) -> AnnR
where
    I: UsearchIndex + Send + Sync + 'static,
{
    let (primary_keys, distances, mut column_values, target_column, target_primary_ids) = {
        let table = table.read().unwrap();
        // The index's target column isn't one of the table's filtering
        // columns: if asked for, it is reconstructed from the index itself,
        // below, once the table's lock is no longer held.
        let target_column = (!return_columns.is_empty())
            .then(|| table.target_column(partition.partition_id.index_id()))
            .flatten()
            .filter(|target_column| return_columns.contains(target_column));
        let mut primary_keys = Vec::new();
        let mut distances = Vec::new();
        let mut column_values = empty_column_values(return_columns);
        let mut target_primary_ids = Vec::new();
        for result in matches {
            let (primary_id, distance) = result?;
            let Some(primary_key) = table.primary_key(partition.partition_id, primary_id) else {
                debug!(
                    "not defined primary key for partition_id {partition_id:?} \
                    and primary_id {primary_id:?}",
                    partition_id = partition.partition_id,
                );
                continue;
            };
            primary_keys.push(primary_key);
            distances.push(distance);
            if target_column.is_some() {
                target_primary_ids.push(primary_id);
            }
            for (column, values) in &mut column_values {
                if Some(column) != target_column.as_ref() {
                    values.push(table.column_value_for(partition.partition_id, primary_id, column));
                }
            }
        }
        (
            primary_keys,
            distances,
            column_values,
            target_column,
            target_primary_ids,
        )
    };

    // Reconstructing a vector calls into usearch, which must not happen while
    // holding the table's lock: filtered_ann() takes that lock from inside a
    // usearch search, so the two locks would be taken in opposite orders.
    if let Some(target_column) = target_column {
        let values = column_values
            .get_mut(&target_column)
            .expect("target_column is one of the return_columns");
        for primary_id in target_primary_ids {
            values.push(reconstruct_target_vector(partition, primary_id)?);
        }
    }

    Ok((primary_keys, distances, column_values))
}

#[hotpath::measure]
fn ann<I>(
    partition: &PartitionState<I>,
    tx_ann: oneshot::Sender<AnnR>,
    table: &Arc<RwLock<impl TableSearch>>,
    embedding: Vector,
    limit: Limit,
    return_columns: Arc<[ColumnName]>,
) where
    I: UsearchIndex + Send + Sync + 'static,
{
    tx_ann
        .send(
            partition
                .idx
                .search(&embedding, limit)
                .map_err(|err| anyhow!("ann: search failed: {err}"))
                .and_then(|matches| collect_results(partition, table, &return_columns, matches)),
        )
        .unwrap_or_else(|_| trace!("ann: unable to send response"));
}

#[hotpath::measure]
fn filtered_ann<I>(
    partition: &PartitionState<I>,
    tx_ann: oneshot::Sender<AnnR>,
    table: &Arc<RwLock<impl TableSearch>>,
    embedding: Vector,
    filter: Filter,
    limit: Limit,
    return_columns: Arc<[ColumnName]>,
) where
    I: UsearchIndex + Send + Sync + 'static,
{
    let id_ok = |primary_id: PrimaryId| {
        let table = table.read().unwrap();
        filter
            .restrictions
            .iter()
            .all(|restriction| table.is_valid_for(partition.partition_id, primary_id, restriction))
    };

    tx_ann
        .send(
            partition
                .idx
                .filtered_search(&embedding, limit, id_ok)
                .map_err(|err| anyhow!("ann: search failed: {err}"))
                .and_then(|matches| collect_results(partition, table, &return_columns, matches)),
        )
        .unwrap_or_else(|_| trace!("ann: unable to send response"));
}

#[hotpath::measure]
fn check_memory_allocation(
    msg: &Message,
    rx_allocate: &watch::Receiver<Allocate>,
    allocate_prev: &mut Allocate,
    key: &IndexKey,
) -> bool {
    if !matches!(msg, Message::Modify(VsIndexModify::AddVector { .. })) {
        return true;
    }

    let allocate = *rx_allocate.borrow();
    if allocate == Allocate::Cannot {
        if *allocate_prev == Allocate::Can {
            error!("Unable to add vector for index {key}: not enough memory to reserve more space");
        }
        *allocate_prev = allocate;
        return false;
    }
    *allocate_prev = allocate;
    true
}

/// Pack a vector into one bit per dimension, for a 1-bit quantized index.
/// The first dimension of each group of 8 becomes the byte's most significant
/// bit, which is the order usearch itself uses when it reads such a vector
/// back. Bit order doesn't affect a search - Hamming distance is the same
/// under any bit permutation applied to both the stored and the query vectors
/// - but it does decide which bit each dimension is reported as.
fn f32_to_b1x8(f32_vec: &[f32]) -> Vec<b1x8> {
    fn chunk_to_byte(chunk: impl Iterator<Item = f32>) -> b1x8 {
        chunk.enumerate().fold(b1x8(0u8), |byte, (i, val)| {
            if val > 0.0 {
                b1x8(byte.0 | (1 << (7 - i)))
            } else {
                byte
            }
        })
    }

    // Pre-calculate total capacity to avoid reallocation when pushing the remainder chunk
    let capacity = f32_vec.len().div_ceil(8);
    let mut bytes = Vec::<b1x8>::with_capacity(capacity);

    let (chunks, remainder) = f32_vec.as_chunks::<8>();
    bytes.extend(
        chunks
            .iter()
            .map(|chunk| chunk_to_byte(chunk.iter().copied())),
    );

    if !remainder.is_empty() {
        bytes.push(chunk_to_byte(remainder.iter().copied()));
    }
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;
    use crate::IndexKey;
    use crate::ShippingLabel;
    use crate::memory;
    use crate::table::IndexIdGenerator;
    use crate::table::MockTableSearch;
    use crate::vs_index::VsIndexModifyExt;
    use crate::vs_index::VsIndexSearchExt;
    use crate::worker;
    use mockall::predicate::*;
    use rstest::rstest;
    use scylla::value::CqlValue;
    use std::num::NonZeroUsize;
    use std::time::Duration;
    use tokio::runtime::Handle;
    use tokio::sync::watch;
    use tokio::task;
    use tokio::time;
    use usearch::b1x8;

    fn add_concurrently(
        partition_id: PartitionId,
        index: mpsc::Sender<VsIndexModify>,
        threads: usize,
        adds_per_worker: usize,
        dimensions: NonZeroUsize,
    ) -> Vec<task::JoinHandle<()>> {
        let mut add_handles = Vec::new();
        for worker in 0..threads {
            let actor = index.clone();
            add_handles.push(tokio::spawn(async move {
                for offset in 0..adds_per_worker {
                    let id = (worker * adds_per_worker + offset) as u64;
                    actor
                        .add_vector(
                            partition_id,
                            id.into(),
                            Arc::new(vec![0.0f32; dimensions.get()].into()),
                            ShippingLabel::empty(),
                        )
                        .await
                        .unwrap();
                }
            }));
        }
        add_handles
    }

    fn search_concurrently(
        index_key: IndexKey,
        index: mpsc::Sender<VsIndexSearch>,
        threads: usize,
        searches_per_worker: usize,
        dimensions: NonZeroUsize,
    ) -> Vec<task::JoinHandle<()>> {
        let mut search_handles = Vec::new();
        for _ in 0..threads {
            let actor = index.clone();
            let index_key = index_key.clone();
            search_handles.push(tokio::spawn(async move {
                for _ in 0..searches_per_worker {
                    let limit = NonZeroUsize::new(5).unwrap().into();
                    let _ = actor
                        .ann(
                            index_key.clone(),
                            vec![0.0f32; dimensions.get()].into(),
                            limit,
                            Arc::new([]),
                        )
                        .await;
                }
            }));
        }
        search_handles
    }

    async fn wait_for_count(
        search: &mpsc::Sender<VsIndexSearch>,
        index_key: IndexKey,
        expected_count: usize,
    ) -> anyhow::Result<()> {
        Ok(time::timeout(Duration::from_secs(10), async {
            while search.count(index_key.clone()).await.unwrap() != expected_count {
                task::yield_now().await;
            }
        })
        .await?)
    }

    #[tokio::test]
    async fn add_or_replace_size_ann() {
        let (_, config_rx) = watch::channel(Arc::new(Config::default()));
        let (internals_tx, _rx) = mpsc::channel(100);

        let options = IndexOptions {
            dimensions: 3,
            metric: MetricKind::L2sq,
            ..Default::default()
        };
        let threads = perf::num_workers().into();
        let table = Arc::new(RwLock::new(MockTableSearch::new()));
        let index_key = IndexKey::new(&"vector".into(), &"store".into());
        let (modify, search) = new(
            move || Ok(Arc::new(ThreadedUsearchIndex::new(options, threads)?)),
            index_key.clone(),
            NonZeroUsize::new(3).unwrap().into(),
            Arc::clone(&table),
            worker::new(),
            memory::new(internals_tx, config_rx),
        )
        .unwrap();

        let index_id = IndexIdGenerator::new().next(true).unwrap();
        let partition_id = PartitionId::global(index_id);
        modify
            .add_vector(
                partition_id,
                1.into(),
                Arc::new(vec![1., 1., 1.].into()),
                ShippingLabel::empty(),
            )
            .await
            .unwrap();
        modify
            .add_vector(
                partition_id,
                2.into(),
                Arc::new(vec![2., -2., 2.].into()),
                ShippingLabel::empty(),
            )
            .await
            .unwrap();
        modify
            .add_vector(
                partition_id,
                3.into(),
                Arc::new(vec![3., 3., 3.].into()),
                ShippingLabel::empty(),
            )
            .await
            .unwrap();

        table
            .write()
            .unwrap()
            .expect_index_id()
            .with(eq(index_key.clone()))
            .returning(move |_| Some(index_id));

        table.write().unwrap().expect_partition_id().returning({
            let index_key = index_key.clone();
            move |key, restrictions| {
                assert_eq!(key, &index_key);
                assert!(restrictions.is_none());
                Some((partition_id, None))
            }
        });
        wait_for_count(&search, index_key.clone(), 3).await.unwrap();

        table
            .write()
            .unwrap()
            .expect_primary_key()
            .with(eq(partition_id), eq(PrimaryId::from(2)))
            .once()
            .returning(|_, _| Some([CqlValue::Int(2)].into()));

        let (primary_keys, distances, _) = search
            .ann(
                index_key.clone(),
                vec![2.2, -2.2, 2.2].into(),
                NonZeroUsize::new(1).unwrap().into(),
                Arc::new([]),
            )
            .await
            .unwrap();
        assert_eq!(primary_keys.len(), 1);
        assert_eq!(distances.len(), 1);
        assert_eq!(primary_keys.first().unwrap(), &[CqlValue::Int(2)].into());

        modify
            .remove_vector(partition_id, 3.into(), ShippingLabel::empty())
            .await
            .unwrap();
        wait_for_count(&search, index_key.clone(), 2).await.unwrap();
        modify
            .add_vector(
                partition_id,
                3.into(),
                Arc::new(vec![2.1, -2.1, 2.1].into()),
                ShippingLabel::empty(),
            )
            .await
            .unwrap();
        wait_for_count(&search, index_key.clone(), 3).await.unwrap();

        table
            .write()
            .unwrap()
            .expect_primary_key()
            .with(eq(partition_id), eq(PrimaryId::from(3)))
            .once()
            .returning(|_, _| Some([CqlValue::Int(3)].into()));

        time::timeout(Duration::from_secs(10), async {
            while search
                .ann(
                    index_key.clone(),
                    vec![2.2, -2.2, 2.2].into(),
                    NonZeroUsize::new(1).unwrap().into(),
                    Arc::new([]),
                )
                .await
                .unwrap()
                .0
                .first()
                .unwrap()
                != &[CqlValue::Int(3)].into()
            {
                task::yield_now().await;
            }
        })
        .await
        .unwrap();

        modify
            .remove_vector(partition_id, 3.into(), ShippingLabel::empty())
            .await
            .unwrap();

        wait_for_count(&search, index_key.clone(), 2).await.unwrap();

        table
            .write()
            .unwrap()
            .expect_primary_key()
            .with(eq(partition_id), eq(PrimaryId::from(2)))
            .once()
            .returning(|_, _| Some([CqlValue::Int(2)].into()));

        let (primary_keys, distances, _) = search
            .ann(
                index_key,
                vec![2.2, -2.2, 2.2].into(),
                NonZeroUsize::new(1).unwrap().into(),
                Arc::new([]),
            )
            .await
            .unwrap();
        assert_eq!(primary_keys.len(), 1);
        assert_eq!(distances.len(), 1);
        assert_eq!(primary_keys.first().unwrap(), &[CqlValue::Int(2)].into());
    }

    /// Build an index holding the given vector under primary id 1, then run an
    /// ANN request which asks for the value of the index's own target column.
    async fn ann_asking_for_target_column<I: UsearchIndex + Send + Sync + 'static>(
        index_fn: impl FnOnce() -> anyhow::Result<Arc<I>> + Clone + Send + Sync + 'static,
        vector: Vec<f32>,
    ) -> AnnR {
        let (_, config_rx) = watch::channel(Arc::new(Config::default()));
        let (internals_tx, _rx) = mpsc::channel(100);

        let table = Arc::new(RwLock::new(MockTableSearch::new()));
        let index_key = IndexKey::new(&"vector".into(), &"store".into());
        let (modify, search) = new(
            index_fn,
            index_key.clone(),
            NonZeroUsize::new(vector.len()).unwrap().into(),
            Arc::clone(&table),
            worker::new(),
            memory::new(internals_tx, config_rx),
        )
        .unwrap();

        let index_id = IndexIdGenerator::new().next(true).unwrap();
        let partition_id = PartitionId::global(index_id);
        modify
            .add_vector(
                partition_id,
                1.into(),
                Arc::new(vector.clone().into()),
                ShippingLabel::empty(),
            )
            .await
            .unwrap();

        {
            let mut table = table.write().unwrap();
            table
                .expect_index_id()
                .with(eq(index_key.clone()))
                .returning(move |_| Some(index_id));
            table.expect_partition_id().returning({
                let index_key = index_key.clone();
                move |key, restrictions| {
                    assert_eq!(key, &index_key);
                    assert!(restrictions.is_none());
                    Some((partition_id, None))
                }
            });
            table
                .expect_primary_key()
                .returning(|_, _| Some([CqlValue::Int(1)].into()));
            table
                .expect_target_column()
                .with(eq(index_id))
                .returning(|_| Some("embedding".into()));
        }
        wait_for_count(&search, index_key.clone(), 1).await.unwrap();

        search
            .ann(
                index_key,
                vector.into(),
                NonZeroUsize::new(1).unwrap().into(),
                Arc::new(["embedding".into()]),
            )
            .await
    }

    /// An ANN request may ask for the value of the index's own target column -
    /// the one holding the vector. No such value is stored in the table, so it
    /// is reconstructed from the index itself, in whatever quantization the
    /// index keeps it in: exactly for f32 (the default an index is created
    /// with), rounded for f16, and one bit per dimension for b1.
    #[rstest]
    #[case::f32(ScalarKind::F32, MetricKind::L2sq,
        vec![std::f32::consts::PI, std::f32::consts::E, -std::f32::consts::SQRT_2],
        vec![std::f32::consts::PI, std::f32::consts::E, -std::f32::consts::SQRT_2])]
    #[case::f16(ScalarKind::F16, MetricKind::L2sq,
        vec![std::f32::consts::PI, std::f32::consts::E, -std::f32::consts::SQRT_2],
        vec![3.140625, 2.71875, -1.4140625])]
    // More than 8 dimensions, in an asymmetric pattern, so that a b1 vector
    // packed in the wrong bit order - within a byte or in the partial byte at
    // the end - comes back different.
    #[case::b1(ScalarKind::B1, MetricKind::Hamming,
        vec![1., 1., 0., 1., 0., 0., 0., 1., 1., 0., 0.],
        vec![1., 1., 0., 1., 0., 0., 0., 1., 1., 0., 0.])]
    #[tokio::test]
    async fn ann_returns_reconstructed_target_column(
        #[case] quantization: ScalarKind,
        #[case] metric: MetricKind,
        #[case] vector: Vec<f32>,
        #[case] expected: Vec<f32>,
    ) {
        let options = IndexOptions {
            dimensions: vector.len(),
            metric,
            quantization,
            ..Default::default()
        };
        let threads = perf::num_workers().into();
        let (_, _, column_values) = ann_asking_for_target_column(
            move || Ok(Arc::new(ThreadedUsearchIndex::new(options, threads)?)),
            vector,
        )
        .await
        .unwrap();

        assert_eq!(
            column_values.get(&"embedding".into()).unwrap(),
            &vec![Some(CqlValue::Vector(
                expected.into_iter().map(CqlValue::Float).collect()
            ))]
        );
    }

    /// A usearch index which fails to reconstruct a vector, but is otherwise
    /// a normal one.
    struct FailingGetVector(ThreadedUsearchIndex);

    impl UsearchIndex for FailingGetVector {
        fn reserve(&self, size: usize) -> anyhow::Result<()> {
            self.0.reserve(size)
        }

        fn capacity(&self) -> usize {
            self.0.capacity()
        }

        fn add(&self, primary_id: PrimaryId, vector: &Vector) -> anyhow::Result<()> {
            self.0.add(primary_id, vector)
        }

        fn remove(&self, primary_id: PrimaryId) -> anyhow::Result<bool> {
            self.0.remove(primary_id)
        }

        fn search(
            &self,
            vector: &Vector,
            limit: Limit,
        ) -> anyhow::Result<impl Iterator<Item = anyhow::Result<(PrimaryId, Distance)>>> {
            self.0.search(vector, limit)
        }

        fn filtered_search(
            &self,
            vector: &Vector,
            limit: Limit,
            filter: impl Fn(PrimaryId) -> bool,
        ) -> anyhow::Result<impl Iterator<Item = anyhow::Result<(PrimaryId, Distance)>>> {
            self.0.filtered_search(vector, limit, filter)
        }

        fn get_vector(&self, _primary_id: PrimaryId) -> anyhow::Result<Option<Vec<f32>>> {
            Err(anyhow!("usearch failed"))
        }

        fn stop(&self) {
            self.0.stop();
        }
    }

    /// A failure to reconstruct the vector must fail the whole request, not be
    /// reported as a successful search with a missing value for the column.
    #[tokio::test]
    async fn ann_fails_if_target_column_cannot_be_reconstructed() {
        let vector = vec![1., 2., 3.];
        let options = IndexOptions {
            dimensions: vector.len(),
            ..Default::default()
        };
        let threads = perf::num_workers().into();
        let err = ann_asking_for_target_column(
            move || {
                Ok(Arc::new(FailingGetVector(ThreadedUsearchIndex::new(
                    options, threads,
                )?)))
            },
            vector,
        )
        .await
        .unwrap_err();

        assert!(err.to_string().contains("usearch failed"), "{err}");
    }

    #[tokio::test]
    async fn allocate_parameter_works() {
        let (memory_tx, mut memory_rx) = mpsc::channel(1);
        let (allocate_tx, allocate_rx) = watch::channel(Allocate::Can);
        let memory_respond = tokio::spawn(async move {
            let Memory::SubscribeAllocate { tx } = memory_rx.recv().await.unwrap();
            _ = tx.send(allocate_rx);
            memory_rx
        });

        let options = IndexOptions {
            dimensions: 3,
            metric: MetricKind::L2sq,
            ..Default::default()
        };
        let threads = perf::num_workers().into();
        let table = Arc::new(RwLock::new(MockTableSearch::new()));
        let index_key = IndexKey::new(&"vector".into(), &"store".into());
        let (modify, search) = new(
            move || Ok(Arc::new(ThreadedUsearchIndex::new(options, threads)?)),
            index_key.clone(),
            NonZeroUsize::new(3).unwrap().into(),
            Arc::clone(&table),
            worker::new(),
            memory_tx,
        )
        .unwrap();
        memory_respond.await.unwrap();

        allocate_tx.send(Allocate::Cannot).unwrap();
        let index_id = IndexIdGenerator::new().next(true).unwrap();
        let partition_id = PartitionId::global(index_id);
        modify
            .add_vector(
                partition_id,
                1.into(),
                Arc::new(vec![1., 1., 1.].into()),
                ShippingLabel::empty(),
            )
            .await
            .unwrap();

        table
            .write()
            .unwrap()
            .expect_index_id()
            .with(eq(index_key.clone()))
            .returning(move |_| Some(index_id));

        assert_eq!(search.count(index_key.clone()).await.unwrap(), 0);

        allocate_tx.send(Allocate::Can).unwrap();
        modify
            .add_vector(
                partition_id,
                1.into(),
                Arc::new(vec![1., 1., 1.].into()),
                ShippingLabel::empty(),
            )
            .await
            .unwrap();

        // Wait for the add operation to complete, as it runs in a separate task.
        wait_for_count(&search, index_key.clone(), 1).await.unwrap();
    }

    #[rstest]
    #[timeout(Duration::from_secs(10))]
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_add_and_search() {
        // By default, Usearch limits concurrent operations (searches, adds) to the number of CPU cores.
        // Exceeding this limit results in a "No available threads to lock" error.
        // This test verifies our concurrency control by spawning a high number of parallel adds and searches (2 x num of cores).
        let (_, config_rx) = watch::channel(Arc::new(Config::default()));
        let (internals_tx, _rx) = mpsc::channel(100);

        let dimensions = NonZeroUsize::new(1024).unwrap();
        let options = IndexOptions {
            dimensions: dimensions.get(),
            metric: MetricKind::L2sq,
            ..Default::default()
        };
        let threads = perf::num_workers().into();
        let table = Arc::new(RwLock::new(MockTableSearch::new()));
        let index_key = IndexKey::new(&"vector".into(), &"store".into());
        let (modify, search) = new(
            move || Ok(Arc::new(ThreadedUsearchIndex::new(options, threads)?)),
            index_key.clone(),
            dimensions.into(),
            Arc::clone(&table),
            worker::new(),
            memory::new(internals_tx, config_rx),
        )
        .unwrap();

        let threads = Handle::current().metrics().num_workers();

        let adds_per_worker = 50;
        let index_id = IndexIdGenerator::new().next(true).unwrap();
        let partition_id = PartitionId::global(index_id);
        table.write().unwrap().expect_partition_id().returning({
            let index_key = index_key.clone();
            move |key, restrictions| {
                assert_eq!(key, &index_key);
                assert!(restrictions.is_none());
                Some((partition_id, None))
            }
        });
        table.write().unwrap().expect_primary_key().returning({
            move |check_partition_id, _| {
                assert_eq!(partition_id, check_partition_id);
                None
            }
        });
        let add_handles = add_concurrently(
            partition_id,
            modify.clone(),
            threads,
            adds_per_worker,
            dimensions,
        );
        let search_handles = search_concurrently(
            index_key.clone(),
            search.clone(),
            threads,
            adds_per_worker,
            dimensions,
        );

        for handle in add_handles {
            handle.await.unwrap();
        }
        for handle in search_handles {
            handle.await.unwrap();
        }

        table
            .write()
            .unwrap()
            .expect_index_id()
            .with(eq(index_key.clone()))
            .returning(move |_| Some(index_id));

        // Wait for expected number of vectors to be added.
        wait_for_count(&search, index_key.clone(), threads * adds_per_worker)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn quantization_to_kind_conversion() {
        assert_eq!(ScalarKind::from(Quantization::F32), ScalarKind::F32);
        assert_eq!(ScalarKind::from(Quantization::F16), ScalarKind::F16);
        assert_eq!(ScalarKind::from(Quantization::BF16), ScalarKind::BF16);
        assert_eq!(ScalarKind::from(Quantization::I8), ScalarKind::I8);
        assert_eq!(ScalarKind::from(Quantization::B1), ScalarKind::B1);
    }

    fn b1x8_to_u8_vec(b1_vec: &[b1x8]) -> Vec<u8> {
        b1_vec.iter().map(|&b| b.0).collect()
    }

    #[test]
    fn f32_to_b1x8_empty() {
        let b1_vec = f32_to_b1x8(&[]);
        assert_eq!(b1_vec.len(), 0);
    }

    #[test]
    fn f32_to_b1x8_single_byte() {
        // =< 0 clears bits and > 0 sets bits, first dimension first
        let b1_vec = f32_to_b1x8(&[1.0, 1.0, 1.0, 1.0, 0.0, 0.0, 0.0, 0.0]);
        assert_eq!(b1_vec.len(), 1);
        assert_eq!(b1x8_to_u8_vec(&b1_vec), &[0b11110000]);
    }

    #[test]
    fn f32_to_b1x8_multiple_bytes() {
        let input = vec![
            1.0, 0.0, 1.0, 0.0, 1.0, 0.0, 1.0, 0.0, // 0b10101010
            -1.0, -1.0, -1.0, -1.0, 1.0, 1.0, 1.0, 1.0, // 0b00001111
        ];
        let b1_vec = f32_to_b1x8(&input);
        assert_eq!(b1_vec.len(), 2);
        assert_eq!(b1x8_to_u8_vec(&b1_vec), &[0b10101010, 0b00001111]);
    }

    #[test]
    fn f32_to_b1x8_large_input() {
        let input = vec![1.0; 64]; // 64 elements = 8 bytes
        let b1_vec = f32_to_b1x8(&input);
        assert_eq!(b1_vec.len(), 8);
        assert_eq!(b1x8_to_u8_vec(&b1_vec), &[0b11111111; 8]);
    }

    #[test]
    fn f32_to_b1x8_remainder() {
        let input = vec![
            1.0, 0.0, 1.0, 0.0, 1.0, 0.0, 1.0, 0.0, // 0b10101010
            1.0, -1.0, 1.0, // 0b10100000
        ];
        let b1_vec = f32_to_b1x8(&input);
        assert_eq!(b1_vec.len(), 2);
        assert_eq!(b1x8_to_u8_vec(&b1_vec), &[0b10101010, 0b10100000]);
    }

    fn partition_with_capacity(capacity: usize) -> PartitionState<RwLock<Simulator>> {
        let config = Arc::new(Config::default());
        let (_tx, rx) = watch::channel(Arc::clone(&config));
        let idx = Simulator::new(
            config,
            rx,
            IndexKey::new(&"ks".to_string().into(), &"idx".to_string().into()),
        );
        let partition = PartitionState::new(PartitionId::from(0u64), idx);
        // Stand in for a reserve: whatever usearch hands back, we track it exactly,
        // so this holds for 2.22 (which over-reserves to a power of two) and for
        // 2.26 (which reserves exactly what was asked for) alike.
        partition.capacity.store(capacity, Ordering::Relaxed);
        partition
    }

    /// The capacity check runs in the actor while adds are still queued on the
    /// worker channel or running on a worker, and `size` only counts the ones that
    /// have finished. `free_threshold` has to cover that whole lag: when it was
    /// just `perf::channel_size()` the actor kept dispatching past `capacity`,
    /// usearch rejected the overflow with "Reserve capacity ahead of insertions!"
    /// and `add` dropped those vectors with a warning.
    #[rstest]
    #[case::single_worker(3, 1)]
    #[case::many_workers(24, 8)]
    #[tokio::test]
    async fn capacity_check_leaves_room_for_every_add_in_flight(
        #[case] channel_size: usize,
        #[case] num_workers: usize,
    ) {
        let capacity = 4096;
        let mut partition = partition_with_capacity(capacity);
        partition.free_threshold = free_threshold(channel_size, num_workers);

        // The worst case the workers can produce: the channel is full and every
        // worker is mid-add, so that many adds are missing from `size`.
        let in_flight = channel_size + num_workers;

        let mut dispatched = 0;
        let mut completed = 0;
        while partition.needs_more_capacity().is_none() {
            dispatched += 1;
            assert!(
                dispatched <= capacity,
                "dispatched {dispatched} adds against a capacity of {capacity}"
            );
            if dispatched - completed > in_flight {
                completed += 1;
                partition.size.fetch_add(1, Ordering::Relaxed);
            }
        }

        assert!(
            dispatched > 0,
            "expected to dispatch before asking for more room"
        );
        assert!(
            completed < dispatched,
            "expected adds to still be in flight when the check fired"
        );
    }

    /// `capacity - size` used to be a bare subtraction: one overshoot wrapped it to
    /// `usize::MAX`, `needs_more_capacity` returned `None` forever and every later
    /// add failed.
    #[tokio::test]
    async fn overshooting_capacity_asks_for_more_instead_of_wrapping() {
        let partition = partition_with_capacity(100);
        partition.size.store(150, Ordering::Relaxed);

        let requested = partition
            .needs_more_capacity()
            .expect("must ask for more room");
        assert!(
            requested > 150,
            "requested {requested} has to cover the 150 vectors already there"
        );
    }
}
