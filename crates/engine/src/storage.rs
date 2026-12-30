use crate::ranges::RangeSet;
use anyhow::{Context, Result, bail};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tracing::warn;

#[cfg(windows)]
use std::os::windows::fs::FileExt;
#[cfg(windows)]
use std::os::windows::io::AsRawHandle;

#[cfg(not(windows))]
use std::os::unix::fs::FileExt;

pub const DEFAULT_HTTP_WRITE_CACHE_MB: u32 = 64;
pub const MAX_HTTP_WRITE_CACHE_MB: u32 = 2048;
const HTTP_WRITE_CACHE_MAX_EXTENT_BYTES: usize = 8 * 1024 * 1024;
const HTTP_WRITE_CACHE_SMALL_EXTENT_BYTES: usize = 1024 * 1024;
const HTTP_WRITE_CACHE_RECENT_WINDOW_SEQS: u64 = 32;

pub fn http_write_cache_bytes_from_mb(mb: u32) -> usize {
    let clamped = mb.min(MAX_HTTP_WRITE_CACHE_MB) as usize;
    clamped.saturating_mul(1024 * 1024)
}

/// Temporarily drops the current worker thread to Windows background I/O priority
/// (`THREAD_MODE_BACKGROUND_BEGIN`) while flushing download buffers so interactive
/// desktop apps, Explorer, and the OS pagefile always preempt download writes on an HDD.
#[cfg(windows)]
pub(crate) struct BackgroundIoGuard {
    active: bool,
}

#[cfg(windows)]
impl BackgroundIoGuard {
    pub(crate) fn enter() -> Self {
        use windows::Win32::System::Threading::{
            GetCurrentThread, SetThreadPriority, THREAD_MODE_BACKGROUND_BEGIN,
        };
        let active =
            unsafe { SetThreadPriority(GetCurrentThread(), THREAD_MODE_BACKGROUND_BEGIN) }.is_ok();
        Self { active }
    }
}

#[cfg(windows)]
impl Drop for BackgroundIoGuard {
    fn drop(&mut self) {
        if self.active {
            use windows::Win32::System::Threading::{
                GetCurrentThread, SetThreadPriority, THREAD_MODE_BACKGROUND_END,
            };
            let _ = unsafe { SetThreadPriority(GetCurrentThread(), THREAD_MODE_BACKGROUND_END) };
        }
    }
}

#[cfg(not(windows))]
pub(crate) struct BackgroundIoGuard;

#[cfg(not(windows))]
impl BackgroundIoGuard {
    pub(crate) fn enter() -> Self {
        Self
    }
}

pub fn part_path_for(save_dir: &Path, filename: &str) -> PathBuf {
    save_dir.join(format!("{filename}.dart.part"))
}

pub fn meta_path_for(save_dir: &Path, filename: &str) -> PathBuf {
    save_dir.join(format!("{filename}.dart.meta"))
}

/// Resolves a non-colliding destination path (`name.ext`, `name (1).ext`, ...).
pub fn resolve_unique_path(save_dir: &Path, filename: &str) -> PathBuf {
    let candidate = save_dir.join(filename);
    if !candidate.exists() {
        return candidate;
    }

    let path = Path::new(filename);
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("download");
    let ext = path.extension().and_then(|e| e.to_str());

    for idx in 1..10_000 {
        let next_name = match ext {
            Some(e) if !e.is_empty() => format!("{stem} ({idx}).{e}"),
            _ => format!("{stem} ({idx})"),
        };
        let next_path = save_dir.join(next_name);
        if !next_path.exists() {
            return next_path;
        }
    }
    save_dir.join(format!("{}_{}", uuid::Uuid::new_v4(), filename))
}

/// Checks whether the target volume has at least `required_bytes` of free space (1x size, never 2x).
pub fn ensure_free_disk_space(dir: &Path, required_bytes: u64) -> Result<()> {
    std::fs::create_dir_all(dir)
        .with_context(|| format!("Failed to create download directory {}", dir.display()))?;

    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
        use windows::core::PCWSTR;

        let mut wide: Vec<u16> = dir.as_os_str().encode_wide().collect();
        wide.push(0);
        let mut free_available: u64 = 0;
        let ok = unsafe {
            GetDiskFreeSpaceExW(
                PCWSTR(wide.as_ptr()),
                Some(&mut free_available),
                None,
                None,
            )
        };
        if ok.is_ok() && free_available < required_bytes {
            bail!(
                "Insufficient disk space: need {} bytes, only {} bytes available in {}",
                required_bytes,
                free_available,
                dir.display()
            );
        }
    }
    #[cfg(not(windows))]
    {
        let _ = required_bytes;
    }

    Ok(())
}

/// Returns free bytes available to the caller on the target directory's volume (or first existing ancestor).
pub fn free_disk_space_bytes(dir: &Path) -> Option<u64> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
        use windows::core::PCWSTR;

        let mut probe = dir;
        while !probe.exists() {
            probe = probe.parent()?;
        }

        let mut wide: Vec<u16> = probe.as_os_str().encode_wide().collect();
        wide.push(0);
        let mut free_available: u64 = 0;
        let ok = unsafe {
            GetDiskFreeSpaceExW(
                PCWSTR(wide.as_ptr()),
                Some(&mut free_available),
                None,
                None,
            )
        };
        ok.is_ok().then_some(free_available)
    }
    #[cfg(not(windows))]
    {
        let _ = dir;
        None
    }
}

#[cfg(windows)]
fn set_ntfs_sparse(file: &File, sparse: bool) -> Result<()> {
    use windows::Win32::Foundation::HANDLE;
    use windows::Win32::System::IO::DeviceIoControl;
    use windows::Win32::System::Ioctl::{FILE_SET_SPARSE_BUFFER, FSCTL_SET_SPARSE};

    let handle = HANDLE(file.as_raw_handle());
    let buf = FILE_SET_SPARSE_BUFFER { SetSparse: sparse };
    let mut bytes_returned = 0u32;
    unsafe {
        DeviceIoControl(
            handle,
            FSCTL_SET_SPARSE,
            Some(&buf as *const _ as *const std::ffi::c_void),
            std::mem::size_of::<FILE_SET_SPARSE_BUFFER>() as u32,
            None,
            0,
            Some(&mut bytes_returned),
            None,
        )?;
    }
    Ok(())
}

#[cfg(not(windows))]
fn set_ntfs_sparse(_file: &File, _sparse: bool) -> Result<()> {
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetaCheckpoint {
    pub url: String,
    pub final_url: Option<String>,
    pub filename: String,
    pub total_size: Option<u64>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub resumable: bool,
    pub completed_ranges: Vec<(u64, u64)>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
}

pub(crate) fn atomic_replace(tmp_path: &Path, dst_path: &Path) -> Result<()> {
    // std::fs::rename uses atomic replace semantics on both Windows NTFS
    // (SetFileInformationByHandle / MoveFileExW MOVEFILE_REPLACE_EXISTING) and POSIX.
    if std::fs::rename(tmp_path, dst_path).is_ok() {
        return Ok(());
    }
    if dst_path.exists() {
        let _ = std::fs::remove_file(dst_path);
    }
    std::fs::rename(tmp_path, dst_path)?;
    Ok(())
}

impl MetaCheckpoint {
    pub fn load(meta_path: &Path) -> Result<Self> {
        let bytes = std::fs::read(meta_path)
            .with_context(|| format!("Failed to read meta file {}", meta_path.display()))?;
        let parsed: Self = serde_json::from_slice(&bytes)
            .with_context(|| format!("Failed to parse meta file {}", meta_path.display()))?;
        Ok(parsed)
    }

    pub fn save_atomic(&self, meta_path: &Path) -> Result<()> {
        if let Some(parent) = meta_path.parent() {
            if !parent.exists() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let tmp_path = meta_path.with_extension("meta.tmp");
        let json = serde_json::to_vec(self)?;
        std::fs::write(&tmp_path, json)?;
        atomic_replace(&tmp_path, meta_path)?;
        Ok(())
    }

    pub fn to_range_set(&self) -> RangeSet {
        RangeSet::from_ranges(self.completed_ranges.clone())
    }
}

/// Single-file positional writer that writes directly into one `.dart.part` file
/// without splitting into separate temp chunk files (zero 2x disk overhead).
/// Only set NTFS sparse attribute for files larger than 2 MiB (small files write sequentially).
const SPARSE_MIN_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct PositionalWriter {
    file: Arc<File>,
    part_path: PathBuf,
    meta_path: PathBuf,
    final_dir: PathBuf,
    filename: String,
    written_bytes: Arc<AtomicU64>,
    marked_sparse: bool,
}

impl PositionalWriter {
    /// Opens or creates `<save_dir>/<filename>.dart.part`.
    /// On Windows NTFS, sets `FSCTL_SET_SPARSE` before `set_len(total_size)` so
    /// high-offset concurrent writes never stall waiting for zero-fill.
    pub fn open_or_create(
        save_dir: &Path,
        filename: &str,
        total_size: Option<u64>,
        resuming: bool,
    ) -> Result<Self> {
        std::fs::create_dir_all(save_dir)?;
        let part_path = part_path_for(save_dir, filename);
        let meta_path = meta_path_for(save_dir, filename);

        if let Some(size) = total_size {
            let already_allocated = if resuming && part_path.exists() {
                std::fs::metadata(&part_path).map(|m| m.len()).unwrap_or(0)
            } else {
                0
            };
            if size > already_allocated {
                ensure_free_disk_space(save_dir, size - already_allocated)?;
            }
        }

        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(!resuming && total_size.is_none())
            .open(&part_path)
            .with_context(|| format!("Failed to open part file {}", part_path.display()))?;

        let mut marked_sparse = false;
        if let Some(size) = total_size {
            if size > SPARSE_MIN_BYTES {
                if let Err(err) = set_ntfs_sparse(&file, true) {
                    warn!("Could not mark {} sparse: {}", part_path.display(), err);
                } else {
                    marked_sparse = true;
                }
            }
            let current_len = file.metadata()?.len();
            if current_len != size {
                file.set_len(size).with_context(|| {
                    format!("Failed to pre-size part file {} to {}", part_path.display(), size)
                })?;
            }
        }

        Ok(Self {
            file: Arc::new(file),
            part_path,
            meta_path,
            final_dir: save_dir.to_path_buf(),
            filename: filename.to_string(),
            written_bytes: Arc::new(AtomicU64::new(0)),
            marked_sparse,
        })
    }

    pub fn part_path(&self) -> &Path {
        &self.part_path
    }

    pub fn meta_path(&self) -> &Path {
        &self.meta_path
    }

    pub fn disk_written_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.written_bytes)
    }

    /// Writes the entire slice at `offset` using positional I/O (safe from concurrent threads).
    pub fn write_all_at(&self, mut offset: u64, mut data: &[u8]) -> Result<()> {
        while !data.is_empty() {
            #[cfg(windows)]
            let written = self.file.seek_write(data, offset)?;
            #[cfg(not(windows))]
            let written = self.file.write_at(data, offset)?;
            if written == 0 {
                bail!("Positional write returned 0 bytes at offset {}", offset);
            }
            self.written_bytes.fetch_add(written as u64, Ordering::Relaxed);
            offset += written as u64;
            data = &data[written..];
        }
        Ok(())
    }

    /// Truncates the part file (used for non-range streams when exact size becomes known at EOF).
    pub fn set_len(&self, len: u64) -> Result<()> {
        self.file.set_len(len)?;
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        self.file.sync_data()?;
        Ok(())
    }

    /// Clears sparse flag (best-effort), removes `.dart.meta`,
    /// and atomically renames `.dart.part` to the final destination (0 ms combine).
    pub fn finalize(self) -> Result<PathBuf> {
        self.finalize_with_overwrite(false)
    }

    pub fn finalize_with_overwrite(self, overwrite: bool) -> Result<PathBuf> {
        if self.marked_sparse {
            if let Err(err) = set_ntfs_sparse(&self.file, false) {
                warn!("Could not clear NTFS sparse attribute (best-effort): {}", err);
            }
        }
        drop(self.file);

        if self.meta_path.exists() {
            let _ = std::fs::remove_file(&self.meta_path);
        }
        let tmp_meta = self.meta_path.with_extension("meta.tmp");
        if tmp_meta.exists() {
            let _ = std::fs::remove_file(tmp_meta);
        }

        let final_path = if overwrite {
            let direct = self.final_dir.join(&self.filename);
            if direct.exists() {
                let _ = std::fs::remove_file(&direct);
            }
            direct
        } else {
            resolve_unique_path(&self.final_dir, &self.filename)
        };
        std::fs::rename(&self.part_path, &final_path).with_context(|| {
            format!(
                "Failed to rename {} -> {}",
                self.part_path.display(),
                final_path.display()
            )
        })?;
        Ok(final_path)
    }
}

struct HttpDirtyExtent {
    data: Vec<u8>,
    last_seq: u64,
}

#[derive(Default)]
struct HttpCacheState {
    dirty: BTreeMap<u64, HttpDirtyExtent>,
    dirty_bytes: usize,
    flushing_bytes: usize,
    flushed_total_bytes: u64,
    seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageOutcome {
    /// Cache budget is 0 — caller should write directly via `write_direct`.
    Direct,
    /// Chunk was coalesced into RAM.
    Buffered {
        need_soft_flush: bool,
        need_hard_flush: bool,
    },
}

/// Bounded, write-only RAM write-coalescing cache for HTTP downloads.
///
/// Replaces concurrent per-worker random-offset `seek_write` calls with large coalesced
/// extents (up to 8 MiB) flushed on a single serialized thread in ascending file-offset
/// elevator order at Windows background I/O priority.
///
/// Lock ordering invariant (deadlock-free):
/// - `flush_lock` is ALWAYS acquired before `state` whenever both are needed.
/// - `state` is NEVER held across `writer.write_all_at` disk I/O.
pub struct HttpWriteCache {
    writer: PositionalWriter,
    budget_bytes: usize,
    max_extent_bytes: usize,
    flush_lock: Mutex<()>,
    state: Mutex<HttpCacheState>,
    bg_flush_running: AtomicBool,
}

impl HttpWriteCache {
    pub fn new(writer: PositionalWriter, budget_bytes: usize) -> Self {
        Self::with_max_extent(writer, budget_bytes, HTTP_WRITE_CACHE_MAX_EXTENT_BYTES)
    }

    pub fn with_max_extent(
        writer: PositionalWriter,
        budget_bytes: usize,
        max_extent_bytes: usize,
    ) -> Self {
        Self {
            writer,
            budget_bytes,
            max_extent_bytes: max_extent_bytes.max(1),
            flush_lock: Mutex::new(()),
            state: Mutex::new(HttpCacheState::default()),
            bg_flush_running: AtomicBool::new(false),
        }
    }

    pub fn budget_bytes(&self) -> usize {
        self.budget_bytes
    }

    pub fn part_path(&self) -> &Path {
        self.writer.part_path()
    }

    pub fn meta_path(&self) -> &Path {
        self.writer.meta_path()
    }

    pub fn disk_written_counter(&self) -> Arc<AtomicU64> {
        self.writer.disk_written_counter()
    }

    pub fn set_len(&self, len: u64) -> Result<()> {
        self.writer.set_len(len)
    }

    pub fn into_writer(self) -> PositionalWriter {
        self.writer
    }

    /// Total bytes ingested through this cache (`dirty + flushing + flushed`).
    /// Invariant across flushes so live download progress/speed never spikes or dips.
    pub fn total_ingested_bytes(&self) -> u64 {
        let st = self.state.lock();
        st.flushed_total_bytes
            .saturating_add(st.dirty_bytes as u64)
            .saturating_add(st.flushing_bytes as u64)
    }

    pub fn dirty_bytes(&self) -> usize {
        self.state.lock().dirty_bytes
    }

    pub fn try_claim_bg_flush(&self) -> bool {
        self.bg_flush_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub fn release_bg_flush(&self) {
        self.bg_flush_running.store(false, Ordering::Release);
    }

    /// Stages a chunk into RAM without doing disk I/O.
    pub fn stage_write(&self, offset: u64, data: &[u8]) -> StageOutcome {
        if data.is_empty() {
            return StageOutcome::Buffered {
                need_soft_flush: false,
                need_hard_flush: false,
            };
        }
        if self.budget_bytes == 0 {
            return StageOutcome::Direct;
        }

        let (dirty_now, total_buffered) = {
            let mut st = self.state.lock();
            st.seq = st.seq.wrapping_add(1);
            let seq = st.seq;
            let max_ext = self.max_extent_bytes;
            let HttpCacheState {
                dirty, dirty_bytes, ..
            } = &mut *st;
            insert_http_write(dirty, dirty_bytes, offset, data, seq, max_ext);
            (st.dirty_bytes, st.dirty_bytes.saturating_add(st.flushing_bytes))
        };

        let hard_limit = self.budget_bytes;
        let soft_limit = (hard_limit / 4).saturating_mul(3);
        StageOutcome::Buffered {
            need_soft_flush: soft_limit > 0 && dirty_now >= soft_limit,
            need_hard_flush: total_buffered >= hard_limit,
        }
    }

    /// Direct serialized pass-through write used when `budget_bytes == 0`.
    pub fn write_direct(&self, offset: u64, data: &[u8]) -> Result<Vec<(u64, u64)>> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let _flush_guard = self.flush_lock.lock();
        let _io_guard = BackgroundIoGuard::enter();
        self.writer.write_all_at(offset, data)?;
        let len = data.len() as u64;
        {
            let mut st = self.state.lock();
            st.flushed_total_bytes = st.flushed_total_bytes.saturating_add(len);
        }
        Ok(vec![(offset, offset.saturating_add(len))])
    }

    /// Non-blocking soft watermark flush (75% -> 50%) in ascending offset elevator order.
    pub fn flush_soft(&self) -> Result<Vec<(u64, u64)>> {
        if self.budget_bytes == 0 {
            return Ok(Vec::new());
        }
        self.flush_to_watermark(self.budget_bytes / 2, false)
    }

    /// Blocking hard watermark flush (100% -> 50%) providing backpressure when disk lags network.
    pub fn flush_hard(&self) -> Result<Vec<(u64, u64)>> {
        if self.budget_bytes == 0 {
            return Ok(Vec::new());
        }
        self.flush_to_watermark(self.budget_bytes / 2, true)
    }

    /// Flushes all remaining dirty extents in ascending offset order (used on pause/completion).
    pub fn flush_all(&self) -> Result<Vec<(u64, u64)>> {
        if self.budget_bytes == 0 {
            return Ok(Vec::new());
        }
        let _flush_guard = self.flush_lock.lock();
        let batch = {
            let mut st = self.state.lock();
            if st.dirty.is_empty() {
                return Ok(Vec::new());
            }
            let drained = std::mem::take(&mut st.dirty);
            let mut out = Vec::with_capacity(drained.len());
            for (off, ext) in drained {
                let len = ext.data.len();
                st.dirty_bytes = st.dirty_bytes.saturating_sub(len);
                st.flushing_bytes = st.flushing_bytes.saturating_add(len);
                out.push((off, ext.data));
            }
            out
        };
        self.write_flushing_batch(batch)
    }

    fn flush_to_watermark(
        &self,
        target_dirty_bytes: usize,
        blocking: bool,
    ) -> Result<Vec<(u64, u64)>> {
        let _flush_guard = if blocking {
            self.flush_lock.lock()
        } else {
            match self.flush_lock.try_lock() {
                Some(g) => g,
                None => return Ok(Vec::new()),
            }
        };

        let trigger_threshold = if blocking {
            self.budget_bytes
        } else {
            (self.budget_bytes / 4).saturating_mul(3)
        };

        let batch = {
            let mut st = self.state.lock();
            let check_bytes = if blocking {
                st.dirty_bytes.saturating_add(st.flushing_bytes)
            } else {
                st.dirty_bytes
            };
            if check_bytes < trigger_threshold || st.dirty_bytes <= target_dirty_bytes {
                return Ok(Vec::new());
            }
            let bytes_to_flush = st.dirty_bytes.saturating_sub(target_dirty_bytes);
            let current_seq = st.seq;

            // Prioritize extents that are large enough for sequential sweeps or older than
            // actively filling chunks, then sort the chosen batch in ascending offset order.
            let mut candidates: Vec<(bool, u64, u64, usize)> = Vec::with_capacity(st.dirty.len());
            for (&off, ext) in &st.dirty {
                let is_small_and_recent = ext.data.len() < HTTP_WRITE_CACHE_SMALL_EXTENT_BYTES
                    && current_seq.saturating_sub(ext.last_seq)
                        < HTTP_WRITE_CACHE_RECENT_WINDOW_SEQS;
                candidates.push((is_small_and_recent, ext.last_seq, off, ext.data.len()));
            }
            candidates.sort_unstable_by_key(|&(small_recent, last_seq, off, _)| {
                (small_recent, last_seq, off)
            });

            let mut chosen_offsets: Vec<u64> = Vec::new();
            let mut picked_bytes = 0usize;
            for (_, _, off, len) in candidates {
                chosen_offsets.push(off);
                picked_bytes = picked_bytes.saturating_add(len);
                if picked_bytes >= bytes_to_flush {
                    break;
                }
            }
            // Elevator sort: ascending file offset for sequential HDD sweeps
            chosen_offsets.sort_unstable();

            let mut out: Vec<(u64, Vec<u8>)> = Vec::with_capacity(chosen_offsets.len());
            for off in chosen_offsets {
                if let Some(ext) = st.dirty.remove(&off) {
                    let len = ext.data.len();
                    st.dirty_bytes = st.dirty_bytes.saturating_sub(len);
                    st.flushing_bytes = st.flushing_bytes.saturating_add(len);
                    out.push((off, ext.data));
                }
            }
            out
        };

        self.write_flushing_batch(batch)
    }

    fn write_flushing_batch(&self, batch: Vec<(u64, Vec<u8>)>) -> Result<Vec<(u64, u64)>> {
        if batch.is_empty() {
            return Ok(Vec::new());
        }
        let batch_total_bytes: usize = batch.iter().map(|(_, d)| d.len()).sum();
        let mut written_ranges = Vec::with_capacity(batch.len());
        let mut written_total_bytes = 0u64;
        let mut first_err: Option<anyhow::Error> = None;

        {
            let _io_guard = BackgroundIoGuard::enter();
            for (off, data) in batch {
                if let Err(err) = self.writer.write_all_at(off, &data) {
                    first_err = Some(err);
                    break;
                }
                let len = data.len() as u64;
                written_total_bytes = written_total_bytes.saturating_add(len);
                written_ranges.push((off, off.saturating_add(len)));
            }
        }

        {
            let mut st = self.state.lock();
            st.flushing_bytes = st.flushing_bytes.saturating_sub(batch_total_bytes);
            st.flushed_total_bytes = st.flushed_total_bytes.saturating_add(written_total_bytes);
        }

        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(written_ranges)
    }
}

fn insert_http_write(
    dirty: &mut BTreeMap<u64, HttpDirtyExtent>,
    dirty_bytes: &mut usize,
    mut offset: u64,
    mut data: &[u8],
    seq: u64,
    max_extent_bytes: usize,
) {
    while !data.is_empty() {
        let take = data.len().min(max_extent_bytes);
        insert_http_write_bounded(
            dirty,
            dirty_bytes,
            offset,
            &data[..take],
            seq,
            max_extent_bytes,
        );
        offset = offset.saturating_add(take as u64);
        data = &data[take..];
    }
}

fn insert_http_write_bounded(
    dirty: &mut BTreeMap<u64, HttpDirtyExtent>,
    dirty_bytes: &mut usize,
    offset: u64,
    slice: &[u8],
    seq: u64,
    max_extent_bytes: usize,
) {
    let end = offset.saturating_add(slice.len() as u64);

    // Fast path: check immediate predecessor (`prev_start <= offset`)
    if let Some((&prev_start, prev_ext)) = dirty.range(..=offset).next_back() {
        let prev_end = prev_start.saturating_add(prev_ext.data.len() as u64);
        if prev_end == offset && prev_ext.data.len().saturating_add(slice.len()) <= max_extent_bytes {
            // Check whether any existing extent overlaps `[offset, end)` before fast-appending
            let has_right_overlap = dirty
                .range(offset..end)
                .next()
                .is_some();
            if !has_right_overlap {
                let prev = dirty.get_mut(&prev_start).unwrap();
                prev.data.extend_from_slice(slice);
                prev.last_seq = seq;
                *dirty_bytes = dirty_bytes.saturating_add(slice.len());
                // Also coalesce with immediate right neighbor if contiguous and within cap
                try_merge_right(dirty, prev_start, seq, max_extent_bytes);
                return;
            }
        }
    }

    // General path: handle any left/right overlap cleanly so extents never overlap.
    // 1. Check predecessor starting strictly before `offset` that overlaps `offset`.
    if let Some((&prev_start, prev_ext)) = dirty.range(..offset).next_back() {
        let prev_end = prev_start.saturating_add(prev_ext.data.len() as u64);
        if prev_end > offset {
            if prev_end >= end {
                // Incoming write is completely contained inside `prev_ext`: overwrite in place.
                let rel_start = (offset - prev_start) as usize;
                let prev = dirty.get_mut(&prev_start).unwrap();
                prev.data[rel_start..rel_start + slice.len()].copy_from_slice(slice);
                prev.last_seq = seq;
                return;
            }
            // Partial overlap on the left: truncate `prev_ext` at `offset`.
            let keep_len = (offset - prev_start) as usize;
            let prev = dirty.get_mut(&prev_start).unwrap();
            let removed = prev.data.len() - keep_len;
            prev.data.truncate(keep_len);
            *dirty_bytes = dirty_bytes.saturating_sub(removed);
        }
    }

    // 2. Remove or trim any extents starting in `[offset, end)`.
    let overlapping_keys: Vec<u64> = dirty.range(offset..end).map(|(&k, _)| k).collect();
    for key in overlapping_keys {
        if let Some(ext) = dirty.remove(&key) {
            let ext_len = ext.data.len();
            let ext_end = key.saturating_add(ext_len as u64);
            *dirty_bytes = dirty_bytes.saturating_sub(ext_len);
            if ext_end > end {
                let trim = (end - key) as usize;
                let tail = ext.data[trim..].to_vec();
                let tail_len = tail.len();
                dirty.insert(
                    end,
                    HttpDirtyExtent {
                        data: tail,
                        last_seq: ext.last_seq,
                    },
                );
                *dirty_bytes = dirty_bytes.saturating_add(tail_len);
            }
        }
    }

    // 3. Insert the new extent (attempting left append if predecessor now touches `offset`).
    let inserted_key = if let Some((&prev_start, prev_ext)) = dirty.range(..offset).next_back() {
        let prev_end = prev_start.saturating_add(prev_ext.data.len() as u64);
        if prev_end == offset && prev_ext.data.len().saturating_add(slice.len()) <= max_extent_bytes
        {
            let prev = dirty.get_mut(&prev_start).unwrap();
            prev.data.extend_from_slice(slice);
            prev.last_seq = seq;
            *dirty_bytes = dirty_bytes.saturating_add(slice.len());
            prev_start
        } else {
            dirty.insert(
                offset,
                HttpDirtyExtent {
                    data: slice.to_vec(),
                    last_seq: seq,
                },
            );
            *dirty_bytes = dirty_bytes.saturating_add(slice.len());
            offset
        }
    } else {
        dirty.insert(
            offset,
            HttpDirtyExtent {
                data: slice.to_vec(),
                last_seq: seq,
            },
        );
        *dirty_bytes = dirty_bytes.saturating_add(slice.len());
        offset
    };

    try_merge_right(dirty, inserted_key, seq, max_extent_bytes);
}

fn try_merge_right(
    dirty: &mut BTreeMap<u64, HttpDirtyExtent>,
    key: u64,
    seq: u64,
    max_extent_bytes: usize,
) {
    let Some((cur_end, cur_len)) = dirty
        .get(&key)
        .map(|e| (key.saturating_add(e.data.len() as u64), e.data.len()))
    else {
        return;
    };
    let can_merge = dirty
        .get(&cur_end)
        .is_some_and(|next| cur_len.saturating_add(next.data.len()) <= max_extent_bytes);
    if can_merge {
        if let Some(next) = dirty.remove(&cur_end) {
            if let Some(cur) = dirty.get_mut(&key) {
                cur.data.extend_from_slice(&next.data);
                cur.last_seq = cur.last_seq.max(seq).max(next.last_seq);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_writes_and_instant_finalize() {
        let dir = tempfile::tempdir().unwrap();
        let writer = PositionalWriter::open_or_create(dir.path(), "test.bin", Some(16), false).unwrap();

        writer.write_all_at(8, b"WORLD123").unwrap();
        writer.write_all_at(0, b"HELLO___").unwrap();

        let final_path = writer.finalize().unwrap();
        assert_eq!(final_path, dir.path().join("test.bin"));
        assert_eq!(std::fs::read(&final_path).unwrap(), b"HELLO___WORLD123");
        assert!(!part_path_for(dir.path(), "test.bin").exists());
        assert!(!meta_path_for(dir.path(), "test.bin").exists());
    }

    #[test]
    fn http_write_cache_coalesces_contiguous_and_out_of_order_writes() {
        let dir = tempfile::tempdir().unwrap();
        let writer = PositionalWriter::open_or_create(dir.path(), "coal.bin", Some(32), false).unwrap();
        let cache = HttpWriteCache::with_max_extent(writer, 1024, 64);

        // Out-of-order writes that bridge into one contiguous extent
        assert_eq!(
            cache.stage_write(16, b"01234567"),
            StageOutcome::Buffered {
                need_soft_flush: false,
                need_hard_flush: false,
            }
        );
        cache.stage_write(0, b"ABCDEFGH");
        cache.stage_write(8, b"IJKLMNOP");
        cache.stage_write(24, b"89abcdef");

        assert_eq!(cache.dirty_bytes(), 32);
        assert_eq!(cache.total_ingested_bytes(), 32);
        assert_eq!(cache.state.lock().dirty.len(), 1);

        let ranges = cache.flush_all().unwrap();
        assert_eq!(ranges, vec![(0, 32)]);
        assert_eq!(cache.dirty_bytes(), 0);
        assert_eq!(cache.total_ingested_bytes(), 32);

        let final_path = cache.into_writer().finalize().unwrap();
        assert_eq!(
            std::fs::read(&final_path).unwrap(),
            b"ABCDEFGHIJKLMNOP0123456789abcdef"
        );
    }

    #[test]
    fn http_write_cache_handles_overlapping_retries_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let writer = PositionalWriter::open_or_create(dir.path(), "overlap.bin", Some(16), false).unwrap();
        let cache = HttpWriteCache::with_max_extent(writer, 1024, 64);

        cache.stage_write(0, b"aaaaBBBBccccDDDD");
        // Overwrite middle in place
        cache.stage_write(4, b"1111");
        // Partial left + right overlap
        cache.stage_write(6, b"222233");
        assert_eq!(cache.dirty_bytes(), 16);

        let ranges = cache.flush_all().unwrap();
        assert_eq!(ranges, vec![(0, 16)]);
        let final_path = cache.into_writer().finalize().unwrap();
        assert_eq!(std::fs::read(&final_path).unwrap(), b"aaaa11222233DDDD");
    }

    #[test]
    fn http_write_cache_evicts_sorted_under_budget_and_preserves_ingested_total() {
        let dir = tempfile::tempdir().unwrap();
        let total = 16 * 1024u64;
        let writer =
            PositionalWriter::open_or_create(dir.path(), "budget.bin", Some(total), false).unwrap();
        // Budget = 8 KiB, max extent = 2 KiB
        let cache = HttpWriteCache::with_max_extent(writer, 8 * 1024, 2 * 1024);

        // Write 8 scattered 2 KiB chunks in reverse order
        for idx in (0..8u64).rev() {
            let off = idx * 2048;
            let payload = vec![(idx as u8) + 1; 2048];
            let outcome = cache.stage_write(off, &payload);
            if matches!(
                outcome,
                StageOutcome::Buffered {
                    need_hard_flush: true,
                    ..
                }
            ) {
                let flushed = cache.flush_hard().unwrap();
                // Verify flushed offsets are in ascending elevator order
                for pair in flushed.windows(2) {
                    assert!(
                        pair[0].0 < pair[1].0,
                        "Expected ascending offset order, got {:?}",
                        flushed
                    );
                }
            }
        }

        assert_eq!(cache.total_ingested_bytes(), total);
        let rest = cache.flush_all().unwrap();
        for pair in rest.windows(2) {
            assert!(pair[0].0 < pair[1].0);
        }
        assert_eq!(cache.dirty_bytes(), 0);
        assert_eq!(cache.total_ingested_bytes(), total);

        let final_path = cache.into_writer().finalize().unwrap();
        let bytes = std::fs::read(&final_path).unwrap();
        assert_eq!(bytes.len(), total as usize);
        for idx in 0..8usize {
            assert!(bytes[idx * 2048..(idx + 1) * 2048].iter().all(|&b| b == (idx as u8) + 1));
        }
    }

    #[test]
    fn http_write_cache_zero_budget_uses_direct_mode() {
        let dir = tempfile::tempdir().unwrap();
        let writer = PositionalWriter::open_or_create(dir.path(), "direct.bin", Some(8), false).unwrap();
        let cache = HttpWriteCache::new(writer, 0);

        assert_eq!(cache.stage_write(0, b"12345678"), StageOutcome::Direct);
        let ranges = cache.write_direct(0, b"12345678").unwrap();
        assert_eq!(ranges, vec![(0, 8)]);
        assert_eq!(cache.total_ingested_bytes(), 8);

        let final_path = cache.into_writer().finalize().unwrap();
        assert_eq!(std::fs::read(&final_path).unwrap(), b"12345678");
    }
}
