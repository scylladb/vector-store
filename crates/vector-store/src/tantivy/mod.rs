/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

mod memory_directory;

use std::collections::BTreeMap;
use std::collections::btree_map;
use std::mem;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::anyhow;
use tantivy::Directory;
use tantivy::IndexWriter;
use tantivy::Opstamp;
use tantivy::ReloadPolicy;
use tantivy::Searcher;
use tantivy::TantivyDocument;
use tantivy::directory::WatchCallback;
use tantivy::directory::WatchHandle;
use tantivy::indexer::IndexWriterOptions;
use tantivy::schema::FAST;
use tantivy::schema::INDEXED;
use tantivy::schema::Schema;
use tantivy::schema::TextOptions;
use tantivy::tokenizer::TextAnalyzer;
use tokio::sync::AcquireError;
use tokio::sync::Notify;
use tokio::sync::Semaphore;
use tokio::sync::SemaphorePermit;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tracing::error;

use crate::AsyncInProgress;
use crate::Config;
use crate::IndexKey;
use crate::memory::Allocate;
use crate::memory::Memory;
use crate::memory::MemoryExt;
use crate::perf;
use crate::table::IndexId;
use crate::table::PrimaryId;
use crate::table::TableSearch;
use crate::worker::Worker;
use crate::worker::WorkerExt;

pub(crate) const COMMIT_INTERVAL: Duration = Duration::from_secs(1);
pub(crate) const MAX_UNCOMMITTED_THRESHOLD: usize = 10_000;

// The most indexing threads one writer has, unless configured.
const DEFAULT_INDEXING_THREADS_PER_INDEX: usize = 8;

/// The indexing threads of all the writers: as many as the service has workers, whatever
/// the number of indexes. A writer holds at least one while it lives, so they also cap
/// the writers alive at once.
struct IndexingThreads {
    pool: Semaphore,
    // The most a writer holds beyond its first one.
    extra_per_index: usize,
    // The write sessions waiting for the first thread of a writer.
    waiting: AtomicUsize,
}

static INDEXING_THREADS: OnceLock<IndexingThreads> = OnceLock::new();

fn indexing_threads_or(per_index: Option<usize>) -> &'static IndexingThreads {
    INDEXING_THREADS.get_or_init(|| IndexingThreads {
        pool: Semaphore::new(perf::num_workers().into()),
        extra_per_index: per_index
            .unwrap_or(DEFAULT_INDEXING_THREADS_PER_INDEX)
            .saturating_sub(1),
        waiting: AtomicUsize::new(0),
    })
}

fn indexing_threads() -> &'static IndexingThreads {
    indexing_threads_or(None)
}

/// Takes the limit of the indexing threads of one index from the configuration. It must run
/// on the runtime of the service, before the first index is created.
pub(crate) fn configure(config: &Config) {
    indexing_threads_or(config.tantivy_indexing_threads_per_index);
}

impl IndexingThreads {
    /// Waits for the first thread of a writer.
    async fn acquire(&self) -> Result<SemaphorePermit<'_>, AcquireError> {
        struct Waiting<'a>(&'a AtomicUsize);

        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }

        if let Ok(thread) = self.pool.try_acquire() {
            return Ok(thread);
        }
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let _waiting = Waiting(&self.waiting);
        self.pool.acquire().await
    }

    /// Whether a write session waits for a thread, all of which the writers alive hold.
    fn awaited(&self) -> bool {
        self.waiting.load(Ordering::Relaxed) > 0
    }
}

/// A writer with the extra indexing threads it holds until it is dropped.
struct Writer {
    writer: IndexWriter,
    // Handed to the reader on commit, which holds them until the documents are searchable.
    uncommitted_docs_in_progress_guards: Vec<AsyncInProgress>,
    _extra_threads: Option<SemaphorePermit<'static>>,
}

impl Writer {
    /// Its session holds its first indexing thread. A writer that starts with a full buffer
    /// takes extra ones, as its index is being built: up to half of those left, so that the next
    /// writers get some too.
    fn new(index: &tantivy::Index, hot: bool) -> anyhow::Result<Self> {
        let threads = indexing_threads();
        let wanted = if hot {
            let available = threads.pool.available_permits();
            threads.extra_per_index.min(available.div_ceil(2))
        } else {
            0
        };
        let extra_threads = (1..=wanted)
            .rev()
            .find_map(|wanted| threads.pool.try_acquire_many(wanted as u32).ok());
        let extra = extra_threads
            .as_ref()
            .map_or(0, SemaphorePermit::num_permits);
        let merge_threads = if extra >= 3 { 2 } else { 1 };
        let options = IndexWriterOptions::builder()
            .num_worker_threads(1 + extra)
            .num_merge_threads(merge_threads)
            .build();
        let writer = index
            .writer_with_options(options)
            .map_err(|e| anyhow!("tantivy: failed to create writer: {e}"))?;
        Ok(Self {
            writer,
            uncommitted_docs_in_progress_guards: Vec::new(),
            _extra_threads: extra_threads,
        })
    }

    fn add_document(
        &mut self,
        doc: TantivyDocument,
        in_progress: AsyncInProgress,
    ) -> tantivy::Result<()> {
        self.writer.add_document(doc)?;
        self.uncommitted_docs_in_progress_guards.push(in_progress);
        Ok(())
    }

    fn rm_document(&mut self, term: tantivy::Term, in_progress: AsyncInProgress) {
        self.writer.delete_term(term);
        self.uncommitted_docs_in_progress_guards.push(in_progress);
    }

    /// Commits the documents to the index and returns the commit opstamp with their in-progress
    /// guards.
    fn commit(&mut self) -> tantivy::Result<(Opstamp, Vec<AsyncInProgress>)> {
        let opstamp = self.writer.commit()?;
        Ok((
            opstamp,
            mem::take(&mut self.uncommitted_docs_in_progress_guards),
        ))
    }

    /// Waits for the merges of the writer and drops it.
    fn finish(self) -> tantivy::Result<()> {
        self.writer.wait_merging_threads()
    }

    /// Whether the merge policy still has segments of the index to merge. Tantivy merges
    /// them while the writer lives and saves the index metadata after each merge.
    fn has_merges_left(&self, index: &tantivy::Index) -> bool {
        index.searchable_segment_metas().is_ok_and(|segments| {
            !self
                .writer
                .get_merge_policy()
                .compute_merge_candidates(&segments)
                .is_empty()
        })
    }

    fn uncommitted_docs(&self) -> usize {
        self.uncommitted_docs_in_progress_guards.len()
    }
}

#[derive(Default)]
struct ReloadState {
    // Committed documents by commit opstamp, held until a reload makes them searchable.
    unsearchable_docs: BTreeMap<Opstamp, Vec<AsyncInProgress>>,
    reloaded_opstamp: Opstamp,
    reload_failed: bool,
}

/// A thin wrapper over the Tantivy reader that reloads it whenever the index metadata changes and
/// drops the in-progress guards of committed documents once they are searchable.
pub(crate) struct Reader {
    // Shared with the reload task.
    inner: Arc<ReaderInner>,
    _meta_watch: WatchHandle,
    // Lets the tick request a reload through the same channel as the watch callback.
    reload_tx: watch::Sender<()>,
}

struct ReaderInner {
    index: tantivy::Index,
    reader: tantivy::IndexReader,
    key: IndexKey,
    reload_state: Mutex<ReloadState>,
    worker: async_channel::Sender<Worker>,
}

impl ReaderInner {
    /// Reloads the reader and drops the guards of the committed documents it made searchable.
    fn reload(&self) {
        // The index meta holds the opstamp of its last commit, so a reload after reading it
        // serves at least that commit.
        let reloaded = self.index.load_metas().and_then(|meta| {
            self.reader.reload()?;
            Ok(meta.opstamp)
        });
        let mut reload_state = self.reload_state.lock().unwrap();
        match reloaded {
            Ok(opstamp) => {
                reload_state.reload_failed = false;
                reload_state.reloaded_opstamp = opstamp;
                reload_state
                    .unsearchable_docs
                    .retain(|committed, _| *committed > opstamp);
            }
            Err(err) => {
                reload_state.reload_failed = true;
                error!("tantivy: failed to reload reader for {}: {err}", self.key);
            }
        }
    }

    /// Runs the reload on the worker and returns once it has finished.
    async fn reload_on_worker(self: &Arc<Self>) {
        let (done_tx, done_rx) = oneshot::channel();
        let inner = Arc::clone(self);
        self.worker
            .spawn_blocking(move || {
                inner.reload();
                _ = done_tx.send(());
            })
            .await;
        _ = done_rx.await;
    }
}

impl Reader {
    fn new(
        index: &tantivy::Index,
        key: &IndexKey,
        worker: async_channel::Sender<Worker>,
    ) -> anyhow::Result<Self> {
        let reader: tantivy::IndexReader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .map_err(|e| anyhow!("tantivy: failed to create reader: {e}"))?;
        let inner = Arc::new(ReaderInner {
            index: index.clone(),
            reader,
            key: key.clone(),
            reload_state: Mutex::new(ReloadState::default()),
            worker,
        });
        let (reload_tx, mut reload_rx) = watch::channel(());
        let callback = {
            let reload_tx = reload_tx.clone();
            move || _ = reload_tx.send(())
        };
        let meta_watch = index
            .directory()
            .watch(WatchCallback::new(callback))
            .map_err(|e| anyhow!("tantivy: failed to watch index metas: {e}"))?;
        tokio::spawn({
            let inner = Arc::clone(&inner);
            async move {
                // The reloads run one at a time, so a reload never stores an older searcher or
                // opstamp after a newer one. Ends when the reader and its watch callback are
                // dropped.
                while reload_rx.changed().await.is_ok() {
                    inner.reload_on_worker().await;
                }
            }
        });
        Ok(Self {
            inner,
            _meta_watch: meta_watch,
            reload_tx,
        })
    }

    pub(crate) fn searcher(&self) -> Searcher {
        self.inner.reader.searcher()
    }

    fn request_reload(&self) {
        _ = self.reload_tx.send(());
    }

    /// Whether committed documents wait for a reload or the last reload failed.
    fn needs_reload(&self) -> bool {
        let reload_state = self.inner.reload_state.lock().unwrap();
        reload_state.reload_failed || !reload_state.unsearchable_docs.is_empty()
    }

    /// Holds the guards until a reload makes its documents searchable.
    fn drop_guards_when_searchable(&self, commit_opstamp: Opstamp, guards: Vec<AsyncInProgress>) {
        let mut reload_state = self.inner.reload_state.lock().unwrap();
        // The watch callback of this commit may have reloaded before the guards got here.
        if commit_opstamp > reload_state.reloaded_opstamp {
            reload_state
                .unsearchable_docs
                .insert(commit_opstamp, guards);
        }
    }
}

#[derive(Default, PartialEq)]
enum WriteSessionState {
    // No session is running.
    #[default]
    Idle,
    // A session is running.
    Running,
    // A session is running and is asked to flush whatever is pending.
    Requested,
}

#[derive(Default)]
struct WriteSession {
    // Changes waiting for the next flush.
    mutations: Vec<Mutation>,
    state: WriteSessionState,
}

pub(crate) struct Index {
    pub(crate) index: tantivy::Index,
    session: Mutex<WriteSession>,
    // Wakes the write session when a flush is requested or the index metadata changes.
    wake: Arc<Notify>,
    _meta_watch: WatchHandle,
    // Closed once the handle of the index is dropped.
    handle: watch::Sender<()>,
    // Refuses writes once the handle of the index is dropped.
    directory: memory_directory::MemoryDirectory,
    pub(crate) reader: Reader,
    pub(crate) schema: Schema,
}

impl Index {
    pub(crate) fn new(
        schema: Schema,
        tokenizer_name: &str,
        tokenizer: TextAnalyzer,
        key: &IndexKey,
        worker: async_channel::Sender<Worker>,
    ) -> anyhow::Result<Self> {
        Self::with_directory(
            memory_directory::MemoryDirectory::default(),
            schema,
            tokenizer_name,
            tokenizer,
            key,
            worker,
        )
    }

    fn with_directory(
        directory: memory_directory::MemoryDirectory,
        schema: Schema,
        tokenizer_name: &str,
        tokenizer: TextAnalyzer,
        key: &IndexKey,
        worker: async_channel::Sender<Worker>,
    ) -> anyhow::Result<Self> {
        let index = tantivy::Index::create(
            directory.clone(),
            schema.clone(),
            tantivy::IndexSettings::default(),
        )
        .map_err(|e| anyhow!("tantivy: failed to create index: {e}"))?;
        index.tokenizers().register(tokenizer_name, tokenizer);
        let reader = Reader::new(&index, key, worker)?;
        let wake = Arc::new(Notify::new());
        let meta_watch = index
            .directory()
            .watch(WatchCallback::new({
                let wake = Arc::clone(&wake);
                move || wake.notify_one()
            }))
            .map_err(|e| anyhow!("tantivy: failed to watch index metas: {e}"))?;
        Ok(Self {
            index,
            session: Mutex::new(WriteSession::default()),
            wake,
            _meta_watch: meta_watch,
            handle: watch::Sender::new(()),
            directory,
            reader,
            schema,
        })
    }

    fn flush(
        self: &Arc<Self>,
        key: &IndexKey,
        worker: &async_channel::Sender<Worker>,
        commit_threshold: usize,
    ) -> bool {
        let mut session = self.session.lock().unwrap();
        let buffered = !session.mutations.is_empty();

        // A new write session starts when none is running, otherwise the running one
        // is asked to flush.
        match session.state {
            WriteSessionState::Idle => {
                if !buffered {
                    return false;
                }
                tokio::spawn(write_session(
                    Arc::clone(self),
                    key.clone(),
                    worker.clone(),
                    commit_threshold,
                ));
            }
            _ => self.wake.notify_one(),
        }
        session.state = WriteSessionState::Requested;
        buffered
    }
}

pub(crate) fn build_schema(text_options: TextOptions) -> Schema {
    let mut schema_builder = Schema::builder();
    schema_builder.add_u64_field("primary_id", INDEXED | FAST);
    schema_builder.add_text_field("text", text_options);
    schema_builder.build()
}

fn create_doc(schema: &Schema, primary_id: PrimaryId, document: &str) -> TantivyDocument {
    let primary_id_field = schema.get_field("primary_id").unwrap();
    let text_field = schema.get_field("text").unwrap();

    let mut doc = TantivyDocument::new();
    doc.add_u64(primary_id_field, u64::from(primary_id));
    doc.add_text(text_field, document);
    doc
}

fn commit(index: &Index, key: &IndexKey, writer: &mut Writer) {
    match writer.commit() {
        Ok((commit_opstamp, guards)) => index
            .reader
            .drop_guards_when_searchable(commit_opstamp, guards),
        // A dropped index refuses writes.
        Err(_) if index.handle.is_closed() => {}
        Err(err) => error!("tantivy: failed to commit for {key}: {err}"),
    }
}

fn add_document(
    writer: &mut Writer,
    schema: &Schema,
    primary_id: PrimaryId,
    document: String,
    in_progress: AsyncInProgress,
) {
    let doc = create_doc(schema, primary_id, &document);
    if let Err(err) = writer.add_document(doc, in_progress) {
        error!("tantivy: failed to add document {primary_id:?}: {err}");
    }
}

fn create_term(schema: &Schema, primary_id: PrimaryId) -> tantivy::Term {
    let primary_id_field = schema.get_field("primary_id").unwrap();
    tantivy::Term::from_field_u64(primary_id_field, u64::from(primary_id))
}

fn remove_document(
    writer: &mut Writer,
    schema: &Schema,
    primary_id: PrimaryId,
    in_progress: AsyncInProgress,
) {
    let term = create_term(schema, primary_id);
    writer.rm_document(term, in_progress);
}

enum Mutation {
    Add {
        primary_id: PrimaryId,
        document: String,
        in_progress: AsyncInProgress,
    },
    Remove {
        primary_id: PrimaryId,
        in_progress: AsyncInProgress,
    },
}

fn apply(index: &Index, key: &IndexKey, writer: &mut Writer, mutations: Vec<Mutation>) {
    for mutation in mutations {
        // Nothing can be written to a dropped index.
        if index.handle.is_closed() {
            return;
        }
        match mutation {
            Mutation::Add {
                primary_id,
                document,
                in_progress,
            } => add_document(writer, &index.schema, primary_id, document, in_progress),
            Mutation::Remove {
                primary_id,
                in_progress,
            } => remove_document(writer, &index.schema, primary_id, in_progress),
        }
    }
    commit(index, key, writer);
}

/// A write session: flushes the pending changes of the index, in turns. A turn waits
/// for an indexing thread and creates a writer. Tantivy merges the segments of the index
/// while the writer lives, so the writer stays until nothing is left to merge. When other
/// sessions wait for a thread, the turn ends after a commit instead, once the merges
/// of the writer are done, so that the sessions take turns. Only the flushes run
/// on the worker; the session itself waits without holding a thread.
async fn write_session(
    index: Arc<Index>,
    key: IndexKey,
    worker: async_channel::Sender<Worker>,
    commit_threshold: usize,
) {
    let ready = |index: &Index| {
        let session = index.session.lock().unwrap();
        session.state == WriteSessionState::Requested || session.mutations.len() >= commit_threshold
    };
    let threads = indexing_threads();
    loop {
        // The first indexing thread of the writer, held from before the writer is created
        // until after it is dropped.
        let _thread = threads.acquire().await;
        // A writer created for a full buffer is taken as one of an index being built.
        let hot = index.session.lock().unwrap().mutations.len() >= commit_threshold;
        let created = tokio::task::spawn_blocking({
            let index = Arc::clone(&index);
            move || Writer::new(&index.index, hot)
        });
        let mut writer = match created.await.unwrap_or_else(|err| Err(err.into())) {
            Ok(writer) => writer,
            Err(err) => {
                error!("{err} for {key}");
                // The changes stay pending for the next flush, which starts a new session.
                index.session.lock().unwrap().state = WriteSessionState::Idle;
                return;
            }
        };
        loop {
            let mutations = {
                let mut session = index.session.lock().unwrap();
                session.state = WriteSessionState::Running;
                mem::take(&mut session.mutations)
            };
            if !mutations.is_empty() || writer.uncommitted_docs() > 0 {
                let (done_tx, done_rx) = oneshot::channel();
                worker
                    .spawn_blocking({
                        let index = Arc::clone(&index);
                        let key = key.clone();
                        move || {
                            apply(&index, &key, &mut writer, mutations);
                            _ = done_tx.send(writer);
                        }
                    })
                    .await;
                let Ok(written) = done_rx.await else {
                    index.session.lock().unwrap().state = WriteSessionState::Idle;
                    return;
                };
                writer = written;
            }

            while !ready(&index) && !index.handle.is_closed() {
                if !writer.has_merges_left(&index.index) && writer.uncommitted_docs() == 0 {
                    break;
                }
                tokio::select! {
                    _ = index.wake.notified() => {}
                    _ = index.handle.closed() => {}
                }
            }
            // A writer with nothing left behind by a failed commit can go.
            let gives_way = threads.awaited() && writer.uncommitted_docs() == 0;
            if !ready(&index) || gives_way {
                break;
            }
        }

        let closed = index.handle.is_closed();
        // The writer goes once its merges are done, which a session that gives way waits
        // for here. The merges of a closed index are abandoned.
        let finished = tokio::task::spawn_blocking(move || {
            if closed {
                return Ok(());
            }
            writer.finish()
        });
        if let Ok(Err(err)) = finished.await {
            error!("tantivy: failed to stop writer for {key}: {err}");
        }
        let mut session = index.session.lock().unwrap();
        if session.state == WriteSessionState::Running && session.mutations.len() < commit_threshold
        {
            session.state = WriteSessionState::Idle;
            return;
        }
    }
}

/// Spawns the task that takes the changes of the index. The changes waiting in the queue
/// are buffered together; once the buffer reaches the threshold, the write session of the index
/// is asked to flush it.
fn spawn_mutations(
    index: Arc<Index>,
    key: IndexKey,
    worker: async_channel::Sender<Worker>,
    commit_threshold: usize,
) -> mpsc::Sender<Mutation> {
    let capacity = perf::channel_size().into();
    let (tx, mut rx) = mpsc::channel(capacity);
    tokio::spawn(async move {
        let mut mutations = Vec::with_capacity(capacity);
        while rx.recv_many(&mut mutations, capacity).await > 0 {
            let pending = {
                let mut session = index.session.lock().unwrap();
                session.mutations.append(&mut mutations);
                session.mutations.len()
            };
            if pending >= commit_threshold {
                index.flush(&key, &worker, commit_threshold);
            }
        }
    });
    tx
}

struct IndexHandle {
    index: Arc<Index>,
    mutations: mpsc::Sender<Mutation>,
    _open: watch::Receiver<()>,
}

impl Drop for IndexHandle {
    fn drop(&mut self) {
        // Ends the commits and merges of the index.
        self.index.directory.close();
    }
}

/// The tantivy indexes of one index key, one per index id.
pub(crate) struct Indexes<T, F> {
    key: IndexKey,
    table: Arc<RwLock<T>>,
    worker: async_channel::Sender<Worker>,
    commit_interval: tokio::time::Interval,
    commit_threshold: usize,
    indexes: BTreeMap<IndexId, IndexHandle>,
    allocate_rx: watch::Receiver<Allocate>,
    allocate_prev: Allocate,
    new_index: F,
}

impl<T, F> Indexes<T, F>
where
    T: TableSearch,
    F: Fn(&IndexKey, async_channel::Sender<Worker>) -> anyhow::Result<Index>,
{
    pub(crate) async fn new(
        key: IndexKey,
        table: Arc<RwLock<T>>,
        worker: async_channel::Sender<Worker>,
        memory: mpsc::Sender<Memory>,
        commit_interval: Duration,
        commit_threshold: usize,
        new_index: F,
    ) -> Self {
        let allocate_rx = memory.subscribe_allocate().await;
        let mut commit_interval = tokio::time::interval(commit_interval);
        commit_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Self {
            key,
            table,
            worker,
            commit_interval,
            commit_threshold,
            indexes: BTreeMap::new(),
            allocate_rx,
            allocate_prev: Allocate::Can,
            new_index,
        }
    }

    pub(crate) async fn add_document(
        &mut self,
        primary_id: PrimaryId,
        document: String,
        mut in_progress: AsyncInProgress,
    ) {
        if !self.can_allocate_memory() {
            return;
        }
        let Some(mutations) = self.get_or_create_queue() else {
            return;
        };
        in_progress.applied();
        _ = mutations
            .send(Mutation::Add {
                primary_id,
                document,
                in_progress,
            })
            .await;
    }

    pub(crate) async fn remove_document(
        &mut self,
        primary_id: PrimaryId,
        in_progress: AsyncInProgress,
    ) {
        let Some(mutations) = self.get_or_create_queue() else {
            return;
        };
        _ = mutations
            .send(Mutation::Remove {
                primary_id,
                in_progress,
            })
            .await;
    }

    pub(crate) fn get(&self, index_key: &IndexKey) -> Option<Arc<Index>> {
        let index_id = self.table.read().unwrap().index_id(index_key)?;
        self.indexes
            .get(&index_id)
            .map(|handle| Arc::clone(&handle.index))
    }

    pub(crate) fn count(&self, index_key: &IndexKey) -> usize {
        self.get(index_key)
            .map(|index| index.reader.searcher().num_docs() as usize)
            .unwrap_or(0)
    }

    pub(crate) async fn commit_interval_tick(&mut self) {
        self.commit_interval.tick().await;
    }

    /// Commits every index with uncommitted documents and requests a reload of every other index
    /// whose committed documents are not searchable yet.
    pub(crate) async fn commit_or_reload(&self) {
        for IndexHandle { index, .. } in self.indexes.values() {
            if !index.flush(&self.key, &self.worker, self.commit_threshold)
                && index.reader.needs_reload()
            {
                index.reader.request_reload();
            }
        }
    }

    fn get_or_create_queue(&mut self) -> Option<&mpsc::Sender<Mutation>> {
        let index_id = self.table.read().unwrap().index_id(&self.key)?;
        let handle = match self.indexes.entry(index_id) {
            btree_map::Entry::Occupied(entry) => entry.into_mut(),
            btree_map::Entry::Vacant(entry) => {
                match (self.new_index)(&self.key, self.worker.clone()) {
                    Ok(index) => {
                        let index = Arc::new(index);
                        let mutations = spawn_mutations(
                            Arc::clone(&index),
                            self.key.clone(),
                            self.worker.clone(),
                            self.commit_threshold,
                        );
                        entry.insert(IndexHandle {
                            _open: index.handle.subscribe(),
                            index,
                            mutations,
                        })
                    }
                    Err(err) => {
                        error!("tantivy: failed to create index for {}: {err}", self.key);
                        return None;
                    }
                }
            }
        };
        Some(&handle.mutations)
    }

    fn can_allocate_memory(&mut self) -> bool {
        let allocate = *self.allocate_rx.borrow();
        if allocate == Allocate::Cannot {
            if self.allocate_prev == Allocate::Can {
                error!(
                    "Unable to add document for index {}: not enough memory",
                    self.key
                );
            }
            self.allocate_prev = allocate;
            return false;
        }
        self.allocate_prev = allocate;
        true
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;
    use std::sync::RwLock;

    use scylla::value::CqlValue;
    use tokio::sync::mpsc;
    use tokio::sync::watch;

    use crate::IndexKey;
    use crate::PrimaryKey;
    use crate::memory::Allocate;
    use crate::memory::Memory;
    use crate::table::IndexIdGenerator;
    use crate::table::MockTableSearch;
    use crate::table::PartitionId;

    pub(crate) fn make_table_with_keys() -> Arc<RwLock<MockTableSearch>> {
        let index_id = IndexIdGenerator::new().next(true).unwrap();
        let partition_id = PartitionId::global(index_id);
        let mut mock = MockTableSearch::new();
        mock.expect_index_id()
            .returning(move |_index_key| Some(index_id));
        mock.expect_partition_id()
            .returning(move |_index_key, _restrictions| Some((partition_id, None)));
        mock.expect_primary_key()
            .returning(|_partition_id, primary_id| {
                let id_val = u64::from(primary_id);
                Some(PrimaryKey::from(vec![CqlValue::BigInt(id_val as i64)]))
            });
        Arc::new(RwLock::new(mock))
    }

    pub(crate) fn make_index_key() -> IndexKey {
        IndexKey::new(&"ks".into(), &"idx".into())
    }

    pub(crate) fn make_memory_actor(allocate: Allocate) -> mpsc::Sender<Memory> {
        let (tx, mut rx) = mpsc::channel::<Memory>(1);
        tokio::spawn(async move {
            let (watch_tx, _) = watch::channel(allocate);
            while let Some(msg) = rx.recv().await {
                match msg {
                    Memory::SubscribeAllocate { tx } => {
                        let _ = tx.send(watch_tx.subscribe());
                    }
                }
            }
        });
        tx
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::thread;

    use rstest::rstest;
    use tantivy::IndexSettings;
    use tantivy::directory::INDEX_WRITER_LOCK;
    use tantivy::directory::RamDirectory;
    use tantivy::schema::TEXT;
    use tantivy::tokenizer::SimpleTokenizer;

    use super::memory_directory::MemoryDirectory;
    use super::test_support::make_index_key;
    use super::test_support::make_memory_actor;
    use super::test_support::make_table_with_keys;
    use super::*;
    use crate::table::MockTableSearch;
    use crate::worker;

    const TEST_COMMIT_THRESHOLD: usize = 3;
    const TEST_COMMIT_INTERVAL: Duration = Duration::from_millis(50);

    fn new_index(
        directory: impl Directory,
        key: &IndexKey,
        worker: async_channel::Sender<Worker>,
    ) -> anyhow::Result<Index> {
        let schema = build_schema(TEXT);
        let index = tantivy::Index::create(directory, schema.clone(), IndexSettings::default())?;
        let reader = Reader::new(&index, key, worker)?;
        let wake = Arc::new(Notify::new());
        let meta_watch = index
            .directory()
            .watch(WatchCallback::new({
                let wake = Arc::clone(&wake);
                move || wake.notify_one()
            }))
            .map_err(|e| anyhow!("tantivy: failed to watch index metas: {e}"))?;
        Ok(Index {
            index,
            session: Mutex::new(WriteSession::default()),
            wake,
            _meta_watch: meta_watch,
            handle: watch::Sender::new(()),
            // Unused: the test picks the directory of the index.
            directory: MemoryDirectory::default(),
            reader,
            schema,
        })
    }

    type NewIndex = Box<dyn Fn(&IndexKey, async_channel::Sender<Worker>) -> anyhow::Result<Index>>;

    /// Indexes that commit only when the test asks them to or on reaching the threshold.
    async fn make_indexes(directory: impl Directory + Clone) -> Indexes<MockTableSearch, NewIndex> {
        make_indexes_with(Box::new(move |key, worker| {
            new_index(directory.clone(), key, worker)
        }))
        .await
    }

    async fn make_indexes_with(new_index: NewIndex) -> Indexes<MockTableSearch, NewIndex> {
        Indexes::new(
            make_index_key(),
            make_table_with_keys(),
            worker::new(),
            make_memory_actor(Allocate::Can),
            Duration::from_secs(3600),
            TEST_COMMIT_THRESHOLD,
            new_index,
        )
        .await
    }

    /// Commits like the interval does until the documents holding the guards are searchable.
    async fn commit_until_searchable(
        indexes: &Indexes<MockTableSearch, NewIndex>,
        mut searchable: mpsc::Receiver<()>,
    ) {
        loop {
            indexes.commit_or_reload().await;
            let recv = tokio::time::timeout(TEST_COMMIT_INTERVAL, searchable.recv());
            if recv.await.is_ok() {
                return;
            }
        }
    }

    fn has_writer(index: &Index) -> bool {
        // A writer holds the writer lock of its index, which is a file in the directory.
        index
            .index
            .directory()
            .exists(&INDEX_WRITER_LOCK.filepath)
            .unwrap()
    }

    #[rstest]
    #[timeout(Duration::from_secs(10))]
    #[tokio::test]
    async fn idle_index_holds_no_writer() {
        let mut indexes = make_indexes(RamDirectory::create()).await;
        let key = make_index_key();

        let (tx, rx) = mpsc::channel(1);
        indexes
            .add_document(1.into(), "first".into(), AsyncInProgress::fullscan(tx))
            .await;
        commit_until_searchable(&indexes, rx).await;
        let index = indexes.get(&key).unwrap();
        while has_writer(&index) {
            tokio::time::sleep(TEST_COMMIT_INTERVAL).await;
        }

        // The next write gets a writer again.
        let (tx, rx) = mpsc::channel(1);
        indexes
            .add_document(2.into(), "second".into(), AsyncInProgress::fullscan(tx))
            .await;
        commit_until_searchable(&indexes, rx).await;

        assert_eq!(indexes.count(&key), 2);
    }

    #[rstest]
    #[timeout(Duration::from_secs(10))]
    #[tokio::test]
    async fn dropped_index_refuses_writes() {
        let directory = MemoryDirectory::default();
        let mut indexes = make_indexes_with(Box::new({
            let directory = directory.clone();
            move |key, worker| {
                let tokenizer = TextAnalyzer::from(SimpleTokenizer::default());
                let schema = build_schema(TEXT);
                Index::with_directory(directory.clone(), schema, "default", tokenizer, key, worker)
            }
        }))
        .await;
        let (tx, rx) = mpsc::channel(1);
        indexes
            .add_document(1.into(), "first".into(), AsyncInProgress::fullscan(tx))
            .await;
        commit_until_searchable(&indexes, rx).await;

        drop(indexes);

        let written = directory.atomic_write(Path::new("file"), b"");
        assert!(written.is_err());
    }

    #[rstest]
    #[timeout(Duration::from_secs(20))]
    #[tokio::test]
    async fn index_written_without_a_break_gives_way_to_another() {
        // The runtime of a test has one worker, so the indexes share one indexing thread.
        let mut busy = make_indexes(RamDirectory::create()).await;
        let mut other = make_indexes(RamDirectory::create()).await;
        let key = make_index_key();

        let (busy_tx, _busy_rx) = mpsc::channel(1);
        let write_busy = async {
            for primary in 0u64.. {
                busy.add_document(
                    primary.into(),
                    "text".into(),
                    AsyncInProgress::fullscan(busy_tx.clone()),
                )
                .await;
            }
        };
        let (tx, rx) = mpsc::channel(1);
        let write_other = async {
            other
                .add_document(0.into(), "text".into(), AsyncInProgress::fullscan(tx))
                .await;
            commit_until_searchable(&other, rx).await;
        };
        tokio::select! {
            _ = write_busy => {}
            _ = write_other => {}
        }

        assert_eq!(other.count(&key), 1);
    }

    #[tokio::test]
    async fn writers_alive_never_exceed_the_cap() {
        const INDEXES: usize = 3;
        // The cap comes from the runtime of the first test that writes an index; all of them
        // run on a runtime like this one.
        let cap = usize::from(perf::num_workers());
        assert!(INDEXES > cap);
        let (tx, mut rx) = mpsc::channel(1);
        let mut all_indexes = Vec::new();
        for _ in 0..INDEXES {
            let mut indexes = make_indexes(RamDirectory::create()).await;
            indexes
                .add_document(
                    0.into(),
                    "text".into(),
                    AsyncInProgress::fullscan(tx.clone()),
                )
                .await;
            all_indexes.push(indexes);
        }
        let key = make_index_key();
        let indexes = all_indexes
            .iter()
            .map(|indexes| indexes.get(&key).unwrap())
            .collect::<Vec<_>>();
        let done = Arc::new(AtomicBool::new(false));
        let peak = thread::spawn({
            let done = Arc::clone(&done);
            move || {
                let mut peak = 0;
                while !done.load(Ordering::Relaxed) {
                    // Counts the writers seen twice in a row: an index has one writer in this
                    // test, so those were all alive at one time.
                    let alive = indexes
                        .iter()
                        .map(|index| has_writer(index))
                        .collect::<Vec<_>>();
                    let alive = indexes
                        .iter()
                        .zip(alive)
                        .filter(|(index, alive)| *alive && has_writer(index))
                        .count();
                    peak = peak.max(alive);
                    thread::yield_now();
                }
                peak
            }
        });

        // Reaching the threshold starts the write of every index.
        for indexes in &mut all_indexes {
            for primary in 1..TEST_COMMIT_THRESHOLD as u64 {
                indexes
                    .add_document(
                        primary.into(),
                        "text".into(),
                        AsyncInProgress::fullscan(tx.clone()),
                    )
                    .await;
            }
        }
        drop(tx);
        rx.recv().await;
        done.store(true, Ordering::Relaxed);
        let peak = peak.join().unwrap();

        assert!((1..=cap).contains(&peak), "{peak} writers alive at once");
    }
}
