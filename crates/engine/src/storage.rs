use crate::ranges::RangeSet;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tracing::warn;

#[cfg(windows)]
use std::os::windows::fs::FileExt;
#[cfg(windows)]
use std::os::windows::io::AsRawHandle;

#[cfg(not(windows))]
use std::os::unix::fs::FileExt;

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
}
