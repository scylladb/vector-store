/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

//! Tantivy's RAM directory with a meta lock that wakes a waiter when it is released.
//!
//! The meta lock keeps the files listed in the index's `meta.json` from being deleted while a
//! reload opens them: reloads and Tantivy's removal of unused files both take it briefly, often
//! at once. The RAM directory's locks are files, and a blocking take of a held one retries every
//! 100 ms, so one of the two slept 100 ms. Like Tantivy's file system directory with its OS lock,
//! this one waits on a condition variable; it still gives up after 10 s.
//!
//! The directory also refuses writes once its index is dropped. Tantivy cannot stop a merge,
//! while a merge that fails to write ends at once.

use std::io;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tantivy::directory::AntiCallToken;
use tantivy::directory::Directory;
use tantivy::directory::DirectoryLock;
use tantivy::directory::FileHandle;
use tantivy::directory::FileSlice;
use tantivy::directory::Lock;
use tantivy::directory::META_LOCK;
use tantivy::directory::RamDirectory;
use tantivy::directory::TerminatingWrite;
use tantivy::directory::WatchCallback;
use tantivy::directory::WatchHandle;
use tantivy::directory::WritePtr;
use tantivy::directory::error::DeleteError;
use tantivy::directory::error::LockError;
use tantivy::directory::error::OpenReadError;
use tantivy::directory::error::OpenWriteError;

/// As long as Tantivy's own wait: 100 tries, 100 ms apart.
const META_LOCK_TIMEOUT: Duration = Duration::from_secs(10);

/// `RamDirectory` with an in-memory meta lock; clones share the files, the lock and
/// whether the directory is closed.
#[derive(Clone, Debug, Default)]
pub(crate) struct MemoryDirectory {
    files: RamDirectory,
    meta_lock: Arc<MetaLock>,
    closed: Arc<AtomicBool>,
}

impl MemoryDirectory {
    /// Makes every later write fail.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
    }
}

fn check_open(closed: &AtomicBool) -> io::Result<()> {
    if closed.load(Ordering::Relaxed) {
        return Err(io::Error::other("the index is dropped"));
    }
    Ok(())
}

/// A file that fails to write once its directory is closed.
struct File {
    file: Box<dyn TerminatingWrite + Send + Sync>,
    closed: Arc<AtomicBool>,
}

impl Write for File {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        check_open(&self.closed)?;
        self.file.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl TerminatingWrite for File {
    fn terminate_ref(&mut self, token: AntiCallToken) -> io::Result<()> {
        self.file.terminate_ref(token)
    }
}

#[cfg(test)]
impl MemoryDirectory {
    /// Blocking takes of the meta lock that found it held.
    pub(crate) fn meta_lock_waits(&self) -> usize {
        self.meta_lock
            .waits
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Whether the meta lock is held, and the condition variable its waiters wait on.
#[derive(Debug, Default)]
struct MetaLock {
    held: Mutex<bool>,
    released: Condvar,
    // Counted under the mutex before waiting, so a test can release once a waiter waits.
    #[cfg(test)]
    waits: std::sync::atomic::AtomicUsize,
}

impl MetaLock {
    // The mutex guards a single flag, so a poisoned one is safe to use.
    fn acquire(self: &Arc<Self>, lock: &Lock) -> Result<DirectoryLock, LockError> {
        let held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let mut held = if lock.is_blocking {
            #[cfg(test)]
            if *held {
                self.waits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            let (held, timeout) = self
                .released
                .wait_timeout_while(held, META_LOCK_TIMEOUT, |held| *held)
                .unwrap_or_else(PoisonError::into_inner);
            if timeout.timed_out() && *held {
                return Err(LockError::LockBusy);
            }
            held
        } else if *held {
            return Err(LockError::LockBusy);
        } else {
            held
        };
        *held = true;
        Ok(DirectoryLock::from(Box::new(MetaLockGuard(Arc::clone(
            self,
        )))))
    }
}

struct MetaLockGuard(Arc<MetaLock>);

impl Drop for MetaLockGuard {
    fn drop(&mut self) {
        *self.0.held.lock().unwrap_or_else(PoisonError::into_inner) = false;
        self.0.released.notify_one();
    }
}

impl Directory for MemoryDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        self.files.get_file_handle(path)
    }

    fn open_read(&self, path: &Path) -> Result<FileSlice, OpenReadError> {
        self.files.open_read(path)
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.files.delete(path)
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.files.exists(path)
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        let io_error = |io_error| OpenWriteError::IoError {
            io_error: Arc::new(io_error),
            filepath: path.to_path_buf(),
        };
        check_open(&self.closed).map_err(io_error)?;
        // The file is buffered once, here.
        let file = self
            .files
            .open_write(path)?
            .into_inner()
            .map_err(|err| io_error(err.into_error()))?;
        Ok(BufWriter::new(Box::new(File {
            file,
            closed: Arc::clone(&self.closed),
        })))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        self.files.atomic_read(path)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        check_open(&self.closed)?;
        self.files.atomic_write(path, data)
    }

    fn sync_directory(&self) -> io::Result<()> {
        self.files.sync_directory()
    }

    fn watch(&self, watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.files.watch(watch_callback)
    }

    fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
        if lock.filepath == META_LOCK.filepath {
            self.meta_lock.acquire(lock)
        } else {
            self.files.acquire_lock(lock)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tantivy::Index;
    use crate::tantivy::test_support::make_index_key;
    use std::thread;
    use std::time::Instant;
    use tantivy::schema::FAST;
    use tantivy::schema::INDEXED;
    use tantivy::schema::STORED;
    use tantivy::schema::Schema;
    use tantivy::schema::TEXT;
    use tantivy::tokenizer::SimpleTokenizer;
    use tantivy::tokenizer::TextAnalyzer;

    fn non_blocking_meta_lock() -> Lock {
        Lock {
            filepath: META_LOCK.filepath.clone(),
            is_blocking: false,
        }
    }

    /// A blocking take of a held meta lock is woken by its release.
    #[test]
    fn a_held_meta_lock_wakes_its_waiter_when_released() {
        let directory = MemoryDirectory::default();
        let held = directory.acquire_lock(&META_LOCK).unwrap();
        let waiter = directory.clone();
        let release = thread::spawn(move || {
            // Counted under the mutex the release takes, so the waiter is already waiting.
            let deadline = Instant::now() + Duration::from_secs(5);
            while waiter.meta_lock_waits() == 0 {
                assert!(Instant::now() < deadline, "the take did not wait");
                thread::yield_now();
            }
            let released = Instant::now();
            drop(held);
            released
        });
        let _lock = directory.acquire_lock(&META_LOCK).unwrap();
        let acquired = Instant::now();
        let released = release.join().unwrap();
        assert_eq!(directory.meta_lock_waits(), 1);
        assert!(acquired >= released);
        // Not by the 10 s timeout.
        let after_release = acquired - released;
        assert!(after_release < Duration::from_secs(5), "{after_release:?}");
    }

    /// A non-blocking take fails while a clone of the directory holds the meta lock.
    #[test]
    fn a_non_blocking_take_fails_while_the_meta_lock_is_held() {
        let directory = MemoryDirectory::default();
        let clone = directory.clone();
        let held = directory.acquire_lock(&META_LOCK).unwrap();
        assert!(matches!(
            clone.acquire_lock(&non_blocking_meta_lock()),
            Err(LockError::LockBusy)
        ));
        drop(held);
        assert!(clone.acquire_lock(&non_blocking_meta_lock()).is_ok());
    }

    /// Other locks, such as the writer's, stay files of the RAM directory.
    #[test]
    fn other_locks_are_unchanged() {
        let directory = MemoryDirectory::default();
        let writer_lock = || Lock {
            filepath: "writer.lock".into(),
            is_blocking: false,
        };
        let held = directory.acquire_lock(&writer_lock()).unwrap();
        assert!(matches!(
            directory.acquire_lock(&writer_lock()),
            Err(LockError::LockBusy)
        ));
        let _meta = directory.acquire_lock(&META_LOCK).unwrap();
        drop(held);
        assert!(directory.acquire_lock(&writer_lock()).is_ok());
    }

    /// A closed directory fails the writes to its files, those opened before included.
    #[test]
    fn a_closed_directory_refuses_writes() {
        let directory = MemoryDirectory::default();
        let meta = Path::new("meta");
        directory.atomic_write(meta, b"kept").unwrap();
        let mut file = directory.open_write(Path::new("open")).unwrap();
        file.write_all(b"written").unwrap();
        file.flush().unwrap();

        directory.clone().close();

        file.write_all(b"refused").unwrap();
        assert!(file.flush().is_err());
        assert!(directory.open_write(Path::new("new")).is_err());
        assert!(directory.atomic_write(meta, b"").is_err());
        assert_eq!(directory.atomic_read(meta).unwrap(), b"kept");
    }

    /// A reload that finds the meta lock held waits for it in the index's directory and goes on
    /// when it is released.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reload_goes_on_as_soon_as_the_meta_lock_is_released() {
        let mut schema = Schema::builder();
        schema.add_u64_field("primary_id", INDEXED | STORED | FAST);
        schema.add_text_field("text", TEXT | STORED);
        let directory = MemoryDirectory::default();
        let index = Index::with_directory(
            directory.clone(),
            schema.build(),
            "default",
            TextAnalyzer::from(SimpleTokenizer::default()),
            &make_index_key(),
            crate::worker::new(),
        )
        .unwrap();
        let held = index.index.directory().acquire_lock(&META_LOCK).unwrap();
        let waiter = directory.clone();
        let release = std::thread::spawn(move || {
            // A reload that never waits in the index's directory fails here.
            let deadline = Instant::now() + Duration::from_secs(5);
            while waiter.meta_lock_waits() == 0 {
                assert!(
                    Instant::now() < deadline,
                    "the reload did not wait for the meta lock"
                );
                std::thread::yield_now();
            }
            let released = Instant::now();
            drop(held);
            released
        });
        // On a blocking thread, as on a worker.
        let inner = Arc::clone(&index.reader.inner);
        let reloaded = tokio::task::spawn_blocking(move || {
            inner.reload();
            Instant::now()
        })
        .await
        .unwrap();
        let released = release.join().unwrap();
        assert_eq!(directory.meta_lock_waits(), 1);
        assert!(reloaded >= released);
        // Not by the 10 s timeout.
        let after_release = reloaded - released;
        assert!(after_release < Duration::from_secs(5), "{after_release:?}");
    }
}
