//! Bounded read coalescing during redb open/recovery. The engine still requests
//! and checks every page. Writes/sync/locks go straight to its ordinary backend.
//! Once open completes, discard these windows and bypass them for normal I/O.
//! This is used under redb's ExclusiveWriter lock; concurrent external writers
//! must not be enabled without revisiting read-window coherence.
use redb::{BackendError, StorageBackend};
use std::{
    collections::VecDeque,
    fmt, io,
    ops::Bound,
    sync::{Arc, Mutex, MutexGuard},
};

const WINDOW_BYTES: usize = 256 * 1024;
const WINDOWS: usize = 8;

struct Window {
    start: u64,
    data: Vec<u8>,
}
struct State {
    enabled: bool,
    windows: VecDeque<Window>,
}
struct Shared<B> {
    prefix: u64,
    inner: B,
    state: Mutex<State>,
}
pub(super) struct Startup<B>(Arc<Shared<B>>);
impl<B> Clone for Startup<B> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<B> fmt::Debug for Startup<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never format cached payloads, even when redb's logging is enabled.
        f.debug_struct("Startup")
            .field("window_bytes", &WINDOW_BYTES)
            .field("windows", &WINDOWS)
            .finish_non_exhaustive()
    }
}
impl<B> Startup<B> {
    #[cfg(test)]
    pub(super) fn new(inner: B) -> Self {
        Self::with_prefix(inner, 0)
    }
    pub(super) fn with_prefix(inner: B, prefix: u64) -> Self {
        Self(Arc::new(Shared {
            prefix,
            inner,
            state: Mutex::new(State {
                enabled: true,
                windows: VecDeque::new(),
            }),
        }))
    }
    fn state(&self) -> Result<MutexGuard<'_, State>, BackendError> {
        self.0
            .state
            .lock()
            .map_err(|_| io::Error::other("startup read cache poisoned").into())
    }
    pub(super) fn finish(&self) -> Result<(), BackendError> {
        let mut state = self.state()?;
        state.enabled = false;
        state.windows = VecDeque::new();
        Ok(())
    }
}
impl<B: StorageBackend> StorageBackend for Startup<B> {
    fn len(&self) -> Result<u64, BackendError> {
        self.0
            .inner
            .len()?
            .checked_sub(self.0.prefix)
            .ok_or_else(|| io::Error::other("truncated primary").into())
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        let mut state = self.state()?;
        let start = offset / WINDOW_BYTES as u64 * WINDOW_BYTES as u64;
        let within = (offset - start) as usize;
        if !state.enabled || out.is_empty() || out.len() > WINDOW_BYTES - within {
            drop(state);
            return self.0.inner.read(self.0.prefix + offset, out);
        }
        if let Some(index) = state.windows.iter().position(|window| {
            window.start == start && within.saturating_add(out.len()) <= window.data.len()
        }) {
            let window = state.windows.remove(index).unwrap();
            out.copy_from_slice(&window.data[within..within + out.len()]);
            state.windows.push_back(window);
            return Ok(());
        }
        let len = match self.len() {
            Ok(len) => len,
            Err(_) => return self.0.inner.read(self.0.prefix + offset, out),
        };
        // Preserve the ordinary backend's exact EOF/error semantics. Small files
        // and reads straddling windows do not benefit from coalescing.
        if len < WINDOW_BYTES as u64
            || offset
                .checked_add(out.len() as u64)
                .is_none_or(|end| end > len)
        {
            return self.0.inner.read(self.0.prefix + offset, out);
        }
        let size = (len - start).min(WINDOW_BYTES as u64) as usize;
        let mut window = if state.windows.len() == WINDOWS {
            state.windows.pop_front().unwrap()
        } else {
            Window {
                start,
                data: Vec::new(),
            }
        };
        window.start = start;
        // A short EOF window may later be reused for a full window. Reserve
        // exactly so Vec's amortized growth cannot exceed the fixed budget.
        window
            .data
            .reserve_exact(size.saturating_sub(window.data.len()));
        window.data.resize(size, 0);
        // A speculative read may touch an unused/bad neighboring block. If it
        // fails, retry only the bytes the engine actually asked for. Never cache
        // a partial fill or suppress an error on the requested range itself.
        if self
            .0
            .inner
            .read(self.0.prefix + start, &mut window.data)
            .is_err()
        {
            return self.0.inner.read(self.0.prefix + offset, out);
        }
        out.copy_from_slice(&window.data[within..within + out.len()]);
        state.windows.push_back(window);
        Ok(())
    }
    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        let mut state = self.state()?;
        if !state.enabled {
            drop(state);
            return self.0.inner.write(self.0.prefix + offset, data);
        }
        // Recovery updates headers/allocator pages too. Serialize invalidation
        // with reads and invalidate even when a write subsequently fails.
        state.windows.clear();
        self.0.inner.write(self.0.prefix + offset, data)
    }
    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        let mut state = self.state()?;
        if !state.enabled {
            drop(state);
            return self.0.inner.set_len(self.0.prefix + len);
        }
        state.windows.clear();
        self.0.inner.set_len(self.0.prefix + len)
    }
    fn sync_data(&self) -> Result<(), BackendError> {
        self.0.inner.sync_data()
    }
    fn close(&self) -> Result<(), BackendError> {
        // Release native locks even after a panic poisoned the temporary cache.
        let mut state = self
            .0
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.enabled = false;
        state.windows.clear();
        drop(state);
        self.0.inner.close()
    }
    fn try_lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<bool, BackendError> {
        self.0.inner.try_lock_range(start, end)
    }
    fn try_lock_shared_range(
        &self,
        start: Bound<u64>,
        end: Bound<u64>,
    ) -> Result<bool, BackendError> {
        self.0.inner.try_lock_shared_range(start, end)
    }
    fn lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.0.inner.lock_range(start, end)
    }
    fn lock_shared_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.0.inner.lock_shared_range(start, end)
    }
    fn unlock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<(), BackendError> {
        self.0.inner.unlock_range(start, end)
    }
    fn query_lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Result<bool, BackendError> {
        self.0.inner.query_lock_range(start, end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::OpenOptions,
        io::{Read, Seek, SeekFrom, Write},
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    struct MemoryState {
        bytes: Mutex<Vec<u8>>,
        reads: Mutex<Vec<usize>>,
        max_read: AtomicUsize,
        syncs: AtomicUsize,
        fail_write: AtomicBool,
        fail_sync: AtomicBool,
    }
    #[derive(Clone)]
    struct Memory(Arc<MemoryState>);
    impl fmt::Debug for Memory {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("Memory")
        }
    }
    impl Memory {
        fn new(data: Vec<u8>) -> Self {
            Self(Arc::new(MemoryState {
                bytes: Mutex::new(data),
                reads: Mutex::new(Vec::new()),
                max_read: AtomicUsize::new(usize::MAX),
                syncs: AtomicUsize::new(0),
                fail_write: AtomicBool::new(false),
                fail_sync: AtomicBool::new(false),
            }))
        }
    }
    impl StorageBackend for Memory {
        fn len(&self) -> Result<u64, BackendError> {
            Ok(self.0.bytes.lock().unwrap().len() as u64)
        }
        fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
            self.0.reads.lock().unwrap().push(out.len());
            if out.len() > self.0.max_read.load(Ordering::Relaxed) {
                return Err(io::Error::other("injected read-ahead failure").into());
            }
            let bytes = self.0.bytes.lock().unwrap();
            let span = bytes
                .get(offset as usize..offset as usize + out.len())
                .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
            out.copy_from_slice(span);
            Ok(())
        }
        fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
            let mut bytes = self.0.bytes.lock().unwrap();
            let end = offset as usize + data.len();
            if bytes.len() < end {
                bytes.resize(end, 0);
            }
            if self.0.fail_write.swap(false, Ordering::Relaxed) {
                let partial = data.len() / 2;
                bytes[offset as usize..offset as usize + partial].copy_from_slice(&data[..partial]);
                return Err(io::Error::other("injected partial write failure").into());
            }
            bytes[offset as usize..end].copy_from_slice(data);
            Ok(())
        }
        fn set_len(&self, len: u64) -> Result<(), BackendError> {
            self.0.bytes.lock().unwrap().resize(len as usize, 0);
            Ok(())
        }
        fn sync_data(&self) -> Result<(), BackendError> {
            self.0.syncs.fetch_add(1, Ordering::Relaxed);
            if self.0.fail_sync.swap(false, Ordering::Relaxed) {
                return Err(io::Error::other("injected sync failure").into());
            }
            Ok(())
        }
    }
    fn pattern(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i ^ (i >> 8) ^ (i >> 16)) as u8).collect()
    }

    #[test]
    fn forward_reverse_and_interleaved_reads_coalesce_with_bounded_memory() {
        let expected = pattern(12 * WINDOW_BYTES + 3 * WINDOW_BYTES / 4);
        let memory = Memory::new(expected.clone());
        let backend = Startup::new(memory.clone());
        let mut out = vec![0; 8192];
        let offsets: Vec<_> = (0..expected.len()).step_by(out.len()).collect();
        for &offset in offsets.iter().chain(offsets.iter().rev()) {
            backend.read(offset as u64, &mut out).unwrap();
            assert_eq!(out, expected[offset..offset + out.len()]);
            let mut header = [0; 128];
            backend.read(0, &mut header).unwrap();
            assert_eq!(header, expected[..128]);
            let state = backend.state().unwrap();
            assert!(state.windows.len() <= WINDOWS);
            assert!(
                state
                    .windows
                    .iter()
                    .map(|w| w.data.capacity())
                    .sum::<usize>()
                    <= WINDOWS * WINDOW_BYTES
            );
        }
        assert!(memory.0.reads.lock().unwrap().len() < offsets.len() / 4);
    }

    #[test]
    fn writes_resizes_and_runtime_handoff_cannot_serve_stale_bytes() {
        let memory = Memory::new(pattern(WINDOW_BYTES + 32));
        let backend = Startup::new(memory.clone());
        let mut out = [0; 16];
        backend.read(0, &mut out).unwrap();
        backend.write(8, b"changed!").unwrap();
        backend.read(0, &mut out).unwrap();
        assert_eq!(&out[8..], b"changed!");
        backend.set_len(11).unwrap();
        assert!(backend.read(8, &mut [0; 4]).is_err());
        let mut tail = [0; 3];
        backend.read(8, &mut tail).unwrap();
        assert_eq!(&tail, b"cha");
        backend.set_len((WINDOW_BYTES + 32) as u64).unwrap();
        backend.read(11, &mut out).unwrap();
        assert_eq!(out, [0; 16]);
        backend.sync_data().unwrap();
        assert_eq!(memory.0.syncs.load(Ordering::Relaxed), 1);
        backend.finish().unwrap();
        assert!(backend.state().unwrap().windows.is_empty());
        memory.write(0, b"fresh bytes here").unwrap();
        backend.read(0, &mut out).unwrap();
        assert_eq!(&out, b"fresh bytes here");
        assert_eq!(*memory.0.reads.lock().unwrap().last().unwrap(), 16);
    }

    #[test]
    fn failed_speculation_retries_exact_read_and_preserves_eof() {
        let expected = pattern(WINDOW_BYTES + 32);
        let memory = Memory::new(expected.clone());
        memory.0.max_read.store(8192, Ordering::Relaxed);
        let backend = Startup::new(memory.clone());
        let mut out = [0; 32];
        backend.read(8192, &mut out).unwrap();
        assert_eq!(out, expected[8192..8224]);
        assert_eq!(*memory.0.reads.lock().unwrap(), [WINDOW_BYTES, 32]);
        assert!(backend.state().unwrap().windows.is_empty());
        assert!(backend.read((expected.len() - 1) as u64, &mut out).is_err());
        backend.read((WINDOW_BYTES - 16) as u64, &mut out).unwrap();
        assert_eq!(out, expected[WINDOW_BYTES - 16..WINDOW_BYTES + 16]);
    }

    #[test]
    fn partial_write_and_sync_errors_propagate_without_cached_old_bytes() {
        let memory = Memory::new(vec![b'a'; WINDOW_BYTES]);
        let backend = Startup::new(memory.clone());
        let mut out = [0; 8];
        backend.read(0, &mut out).unwrap();
        memory.0.fail_write.store(true, Ordering::Relaxed);
        assert!(backend.write(0, b"changed!").is_err());
        backend.read(0, &mut out).unwrap();
        assert_eq!(&out, b"chanaaaa");
        memory.0.fail_sync.store(true, Ordering::Relaxed);
        assert!(backend.sync_data().is_err());
        assert_eq!(memory.0.syncs.load(Ordering::Relaxed), 1);
    }

    fn file_backend(path: &std::path::Path) -> Startup<redb::backends::FileBackend> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .unwrap();
        Startup::new(redb::backends::FileBackend::new(file))
    }
    #[test]
    fn native_file_lock_released_on_close_with_controller_still_alive() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("locks.redb");
        let controller = file_backend(&path);
        let db = redb::Database::builder()
            .create_with_backend(controller.clone())
            .unwrap();
        assert!(redb::Database::open(&path).is_err());
        drop(db);
        // Controller still owns the file descriptor; close must delegate unlock.
        let reopened = redb::Database::open(&path).unwrap();
        drop(reopened);
        drop(controller);
    }

    #[test]
    fn coalesced_recovery_still_rejects_corrupted_payload_pages() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("corruption.redb");
        let mut builder = redb::Database::builder();
        builder
            .set_cache_size(1024 * 1024)
            .set_check_integrity_on_open(true);
        let controller = file_backend(&path);
        let db = builder.create_with_backend(controller.clone()).unwrap();
        controller.finish().unwrap();
        let write = db.begin_write().unwrap();
        let marker = b"unique-payload-corruption-marker";
        {
            let mut table = write
                .open_table(redb::TableDefinition::<u64, &[u8]>::new("body"))
                .unwrap();
            let mut value = vec![0; 8192];
            value[..marker.len()].copy_from_slice(marker);
            for key in 0..64 {
                table.insert(key, value.as_slice()).unwrap();
            }
        }
        write.commit().unwrap();
        drop(db);
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        let mut matches = 0;
        for offset in 0..bytes.len() - marker.len() {
            if bytes[offset..].starts_with(marker) {
                bytes[offset] ^= 128;
                matches += 1;
            }
        }
        assert!(matches >= 64);
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&bytes).unwrap();
        file.sync_data().unwrap();
        assert!(builder.create_with_backend(file_backend(&path)).is_err());
    }
}
