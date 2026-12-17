//! Safe, read-only MD5 + SHA-256 hashing of a completed download file.
//!
//! The daemon-owned destination is the only path input. The file is opened
//! read-only and never written. On Linux every component is opened relative to
//! the previous directory with `O_NOFOLLOW`; the final component is pinned and
//! checked to be a regular file before it is read. After hashing, the ancestor
//! directory chain is reopened descriptor-relative and compared with the
//! originally opened identities, so a replaced ancestor cannot redirect the
//! served result even when the final inode is hard-linked into the new path.
//!
//! On Windows the path must be a drive-letter path on a fixed local drive.
//! UNC, verbatim, device, drive-relative, alternate-stream, reserved-device,
//! and trailing-dot/space names are rejected before any open. The volume root
//! is pinned with `CreateFileW`, then every component is opened with
//! `NtCreateFile` using one-component `OBJECT_ATTRIBUTES` rooted at the
//! previously opened directory handle. Each component is opened with
//! `FILE_OPEN_REPARSE_POINT` and its attribute/reparse tag, object type, file
//! type, and volume identity are checked before it is used as the next root.
//! Symlinks, junctions, mount points, any other reparse point, remote/offline
//! files, and non-disk handles fail closed. The final regular file is read from
//! that same handle; afterwards the handle identity, size, and mtime are
//! rechecked and the whole path is reopened from the drive root component by
//! component and compared with the originally pinned root and ancestor
//! identities. A replaced root, ancestor, or final file therefore fails even
//! when the original file object is still reachable through the old handle.
//!
//! Both digests are calculated in one streaming pass over the same opened
//! handle with a fixed 64 KiB buffer. Identity, size, mtime, and change time
//! (Linux `ctime`, Windows `ChangeTime`) are compared before and after hashing,
//! and the path is reopened without following links to detect a replaced file.
//! The change time catches an ordinary same-size rewrite even when the actor
//! restores last-write time. These checks are best-effort against a same-user
//! actor that can mutate a file during the read or restore metadata afterwards;
//! they do not provide a cryptographic proof of immutability.

use std::fmt;
use std::path::{Component, Path};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const MAX_PATH_BYTES: usize = 32 * 1024;
const HASH_BUFFER_BYTES: usize = 64 * 1024;

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FileHashError {
    InvalidPath,
    UnsupportedPlatform,
    NonLocal,
    Symlink,
    Missing,
    NotRegular,
    Changed,
    Io,
}

impl fmt::Display for FileHashError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidPath => "download file path is invalid",
            Self::UnsupportedPlatform => "download file hashing is unsupported on this platform",
            Self::NonLocal => "download file is not on local storage",
            Self::Symlink => "download file path contains a link",
            Self::Missing => "download file is missing",
            Self::NotRegular => "download file is not a regular file",
            Self::Changed => "download file changed while it was being hashed",
            Self::Io => "download file could not be read",
        };
        f.write_str(message)
    }
}

impl std::error::Error for FileHashError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FileDigests {
    pub md5: String,
    pub sha256: String,
    pub size: u64,
    pub mtime_sec: i64,
    pub mtime_nsec: i64,
    pub ctime_sec: i64,
    pub ctime_nsec: i64,
    pub file_dev: u64,
    pub file_ino: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FileIdentity {
    pub dev: u64,
    pub ino: u64,
    pub size: u64,
    pub mtime_sec: i64,
    pub mtime_nsec: i64,
    pub ctime_sec: i64,
    pub ctime_nsec: i64,
}

pub(crate) fn hash_file(
    path: &str,
    expected_size: Option<u64>,
    cancel: &Arc<AtomicBool>,
) -> Result<FileDigests, FileHashError> {
    let path = validate_path(path)?;
    #[cfg(target_os = "linux")]
    {
        linux::hash(path, expected_size, cancel)
    }
    #[cfg(windows)]
    {
        windows::hash(path, expected_size, cancel)
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = (path, expected_size, cancel);
        Err(FileHashError::UnsupportedPlatform)
    }
}

/// Re-validate that an already-hashed file still has the exact recorded
/// identity. Linux reopens every path component descriptor-relative without
/// following links; Windows reopens the same handle-relative component chain
/// and rejects any reparse point or changed identity.
pub(crate) fn verify_file_identity(
    path: &str,
    expected: &FileIdentity,
) -> Result<(), FileHashError> {
    let path = validate_path(path)?;
    #[cfg(target_os = "linux")]
    {
        linux::verify_identity(path, expected)
    }
    #[cfg(windows)]
    {
        windows::verify_identity(path, expected)
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = (path, expected);
        Err(FileHashError::UnsupportedPlatform)
    }
}

#[cfg(all(test, any(target_os = "linux", windows)))]
fn hash_file_with_hook(
    path: &str,
    expected_size: Option<u64>,
    cancel: &Arc<AtomicBool>,
    hook: impl FnOnce(&Path),
) -> Result<FileDigests, FileHashError> {
    let path = validate_path(path)?;
    #[cfg(target_os = "linux")]
    {
        linux::hash_with_hook_for_test(path, expected_size, cancel, hook)
    }
    #[cfg(windows)]
    {
        windows::hash_with_hook_for_test(path, expected_size, cancel, hook)
    }
}

fn validate_path(path: &str) -> Result<&Path, FileHashError> {
    if path.is_empty()
        || path.len() > MAX_PATH_BYTES
        || path.as_bytes().contains(&0)
        || path.chars().any(char::is_control)
    {
        return Err(FileHashError::InvalidPath);
    }
    let path = Path::new(path);
    if !path.is_absolute() {
        return Err(FileHashError::InvalidPath);
    }
    if path
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(FileHashError::InvalidPath);
    }
    Ok(path)
}

fn stream_digests<F>(
    mut read: F,
    cancel: &Arc<AtomicBool>,
) -> Result<(String, String, u64), FileHashError>
where
    F: FnMut(&mut [u8]) -> std::io::Result<usize>,
{
    use sha2::{Digest as _, Sha256};

    let mut md5 = Md5::new();
    let mut sha256 = Sha256::new();
    let mut buffer = vec![0u8; HASH_BUFFER_BYTES];
    let mut total = 0u64;
    loop {
        if cancel.load(Ordering::SeqCst) {
            return Err(FileHashError::Changed);
        }
        let read_len = read(&mut buffer).map_err(|_| FileHashError::Io)?;
        if read_len == 0 {
            break;
        }
        let chunk = &buffer[..read_len];
        md5.update(chunk);
        sha256.update(chunk);
        total = total.saturating_add(read_len as u64);
    }
    Ok((md5.finish_hex(), format!("{:x}", sha256.finalize()), total))
}

#[cfg(all(test, windows))]
fn stream_digests_with_observer<F, O>(
    mut read: F,
    cancel: &Arc<AtomicBool>,
    mut observe: O,
) -> Result<(String, String, u64), FileHashError>
where
    F: FnMut(&mut [u8]) -> std::io::Result<usize>,
    O: FnMut(u64, usize, u64),
{
    use sha2::{Digest as _, Sha256};

    let mut md5 = Md5::new();
    let mut sha256 = Sha256::new();
    let mut buffer = vec![0u8; HASH_BUFFER_BYTES];
    let mut total = 0u64;
    let mut read_count = 0u64;
    loop {
        if cancel.load(Ordering::SeqCst) {
            return Err(FileHashError::Changed);
        }
        let read_len = read(&mut buffer).map_err(|_| FileHashError::Io)?;
        if read_len == 0 {
            break;
        }
        let chunk = &buffer[..read_len];
        md5.update(chunk);
        sha256.update(chunk);
        total = total.saturating_add(read_len as u64);
        read_count = read_count.saturating_add(1);
        observe(read_count, read_len, total);
    }
    Ok((md5.finish_hex(), format!("{:x}", sha256.finalize()), total))
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use crate::open_location::{self, LocationError};
    use std::ffi::{CStr, CString};
    use std::fs::File;
    use std::io::Read;
    use std::os::fd::{AsRawFd, FromRawFd, RawFd};
    use std::os::unix::ffi::OsStrExt;

    pub(super) fn hash(
        path: &Path,
        expected_size: Option<u64>,
        cancel: &Arc<AtomicBool>,
    ) -> Result<FileDigests, FileHashError> {
        hash_with_hook(path, expected_size, cancel, |_| {})
    }

    fn hash_with_hook(
        path: &Path,
        expected_size: Option<u64>,
        cancel: &Arc<AtomicBool>,
        hook: impl FnOnce(&Path),
    ) -> Result<FileDigests, FileHashError> {
        open_location::validate_local_mount_for_hash(path).map_err(map_location)?;
        let opened = OpenedFile::open(path)?;
        let before = opened.before;
        if let Some(expected) = expected_size {
            if expected != before.size {
                return Err(FileHashError::Changed);
            }
        }
        hook(path);

        let (md5, sha256, total) = stream_digests(|buffer| (&opened.reader).read(buffer), cancel)?;
        if total != before.size || cancel.load(Ordering::SeqCst) {
            return Err(FileHashError::Changed);
        }
        opened.verify_unchanged()?;
        Ok(FileDigests {
            md5,
            sha256,
            size: total,
            mtime_sec: before.mtime_sec,
            mtime_nsec: before.mtime_nsec,
            ctime_sec: before.ctime_sec,
            ctime_nsec: before.ctime_nsec,
            file_dev: before.dev,
            file_ino: before.ino,
        })
    }

    pub(super) fn verify_identity(
        path: &Path,
        expected: &FileIdentity,
    ) -> Result<(), FileHashError> {
        open_location::validate_local_mount_for_hash(path).map_err(map_location)?;
        let opened = OpenedFile::open(path)?;
        if opened.before != *expected {
            return Err(FileHashError::Changed);
        }
        Ok(())
    }

    fn map_location(error: LocationError) -> FileHashError {
        match error {
            LocationError::InvalidPath => FileHashError::InvalidPath,
            LocationError::NonLocal => FileHashError::NonLocal,
            LocationError::Symlink => FileHashError::Symlink,
            LocationError::Missing => FileHashError::Missing,
            LocationError::Unavailable => FileHashError::NotRegular,
            LocationError::LaunchFailed => FileHashError::Io,
            #[cfg(not(any(target_os = "linux", windows)))]
            LocationError::UnsupportedPlatform => FileHashError::UnsupportedPlatform,
        }
    }

    struct OpenedFile {
        reader: File,
        names: Vec<CString>,
        ancestors: Vec<(u64, u64)>,
        before: FileIdentity,
    }

    impl OpenedFile {
        fn open(path: &Path) -> Result<Self, FileHashError> {
            let mut parts = Vec::new();
            let mut rooted = false;
            for component in path.components() {
                match component {
                    Component::RootDir if !rooted => rooted = true,
                    Component::Normal(part) => parts.push(c_name(part)?),
                    Component::CurDir => {}
                    Component::ParentDir | Component::Prefix(_) | Component::RootDir => {
                        return Err(FileHashError::InvalidPath)
                    }
                }
            }
            if !rooted || parts.is_empty() {
                return Err(FileHashError::InvalidPath);
            }

            let mut parent = open_root()?;
            let mut ancestors = vec![dir_identity(&parent)?];
            for name in &parts[..parts.len() - 1] {
                parent = open_at(
                    parent.as_raw_fd(),
                    name,
                    libc::O_PATH | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )?;
                ancestors.push(dir_identity(&parent)?);
            }
            let name = parts[parts.len() - 1].clone();
            let pinned = open_at(
                parent.as_raw_fd(),
                &name,
                libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )?;
            let path_stat = stat_fd(pinned.as_raw_fd())?;
            if path_stat.st_mode & libc::S_IFMT == libc::S_IFLNK {
                return Err(FileHashError::Symlink);
            }
            if path_stat.st_mode & libc::S_IFMT != libc::S_IFREG {
                return Err(FileHashError::NotRegular);
            }
            let before = identity_from_stat(&path_stat);
            // Reopen the pinned regular file through procfs so the read handle
            // refers to exactly the inode that was checked above.
            let reader = File::open(format!("/proc/self/fd/{}", pinned.as_raw_fd()))
                .map_err(|_| FileHashError::Io)?;
            let read_stat = stat_fd(reader.as_raw_fd())?;
            if identity_from_stat(&read_stat) != before {
                return Err(FileHashError::Changed);
            }
            Ok(Self {
                reader,
                names: parts,
                ancestors,
                before,
            })
        }

        fn verify_unchanged(&self) -> Result<(), FileHashError> {
            let after = identity_from_stat(&stat_fd(self.reader.as_raw_fd())?);
            if after != self.before {
                return Err(FileHashError::Changed);
            }
            // Re-walk the exact path from the root using descriptor-relative
            // no-follow components. Comparing every ancestor identity rejects
            // a renamed/replaced directory even when the final inode is
            // hard-linked into the new path.
            let mut parent = open_root()?;
            if dir_identity(&parent)? != self.ancestors[0] {
                return Err(FileHashError::Changed);
            }
            for (index, name) in self.names[..self.names.len() - 1].iter().enumerate() {
                parent = open_at(
                    parent.as_raw_fd(),
                    name,
                    libc::O_PATH | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )?;
                if dir_identity(&parent)? != self.ancestors[index + 1] {
                    return Err(FileHashError::Changed);
                }
            }
            let name = &self.names[self.names.len() - 1];
            let path_fd = open_at(
                parent.as_raw_fd(),
                name,
                libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )?;
            let path_after = identity_from_stat(&stat_fd(path_fd.as_raw_fd())?);
            if path_after != self.before {
                return Err(FileHashError::Changed);
            }
            Ok(())
        }
    }

    fn c_name(part: &std::ffi::OsStr) -> Result<CString, FileHashError> {
        CString::new(part.as_bytes()).map_err(|_| FileHashError::InvalidPath)
    }

    fn open_root() -> Result<File, FileHashError> {
        let fd = unsafe {
            libc::open(
                c"/".as_ptr(),
                libc::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(FileHashError::Io);
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }

    fn open_at(parent: RawFd, name: &CStr, flags: i32) -> Result<File, FileHashError> {
        let fd = unsafe { libc::openat(parent, name.as_ptr(), flags) };
        if fd < 0 {
            let code = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
            return Err(match code {
                libc::ENOENT => FileHashError::Missing,
                libc::ELOOP | libc::ENOTDIR => FileHashError::Symlink,
                _ => FileHashError::Io,
            });
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }

    fn stat_fd(fd: RawFd) -> Result<libc::stat, FileHashError> {
        let mut stat = unsafe { std::mem::zeroed::<libc::stat>() };
        if unsafe { libc::fstat(fd, &mut stat) } != 0 {
            return Err(FileHashError::Io);
        }
        Ok(stat)
    }

    fn dir_identity(file: &File) -> Result<(u64, u64), FileHashError> {
        let stat = stat_fd(file.as_raw_fd())?;
        if stat.st_mode & libc::S_IFMT != libc::S_IFDIR {
            return Err(FileHashError::NotRegular);
        }
        Ok((stat.st_dev, stat.st_ino))
    }

    fn identity_from_stat(stat: &libc::stat) -> FileIdentity {
        FileIdentity {
            dev: stat.st_dev,
            ino: stat.st_ino,
            size: stat.st_size.max(0) as u64,
            mtime_sec: stat.st_mtime,
            mtime_nsec: stat.st_mtime_nsec,
            ctime_sec: stat.st_ctime,
            ctime_nsec: stat.st_ctime_nsec,
        }
    }

    #[cfg(test)]
    pub(super) fn hash_with_hook_for_test(
        path: &Path,
        expected_size: Option<u64>,
        cancel: &Arc<AtomicBool>,
        hook: impl FnOnce(&Path),
    ) -> Result<FileDigests, FileHashError> {
        hash_with_hook(path, expected_size, cancel, hook)
    }
}

#[cfg(windows)]
mod windows {
    use super::*;
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use std::path::Prefix;
    use std::ptr::{null, null_mut};
    use windows_sys::Wdk::Foundation::OBJECT_ATTRIBUTES;
    use windows_sys::Wdk::Storage::FileSystem::{
        NtCreateFile, FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_REPARSE_POINT,
        FILE_SEQUENTIAL_ONLY, FILE_SYNCHRONOUS_IO_NONALERT,
    };
    use windows_sys::Win32::Foundation::{
        CloseHandle, HANDLE, INVALID_HANDLE_VALUE, NTSTATUS, OBJ_CASE_INSENSITIVE,
        STATUS_DELETE_PENDING, STATUS_FILE_IS_A_DIRECTORY, STATUS_INVALID_PARAMETER,
        STATUS_IO_REPARSE_TAG_INVALID, STATUS_IO_REPARSE_TAG_MISMATCH,
        STATUS_IO_REPARSE_TAG_NOT_HANDLED, STATUS_NOT_A_DIRECTORY, STATUS_OBJECT_NAME_INVALID,
        STATUS_OBJECT_NAME_NOT_FOUND, STATUS_OBJECT_PATH_NOT_FOUND, STATUS_OBJECT_PATH_SYNTAX_BAD,
        STATUS_REPARSE, STATUS_REPARSE_OBJECT, STATUS_REPARSE_POINT_ENCOUNTERED,
        STATUS_REPARSE_POINT_NOT_RESOLVED, UNICODE_STRING,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, FileAttributeTagInfo, FileBasicInfo, GetDriveTypeW,
        GetFileInformationByHandle, GetFileInformationByHandleEx, GetFileType, ReadFile,
        BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_DEVICE, FILE_ATTRIBUTE_DIRECTORY,
        FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_OFFLINE, FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS,
        FILE_ATTRIBUTE_RECALL_ON_OPEN, FILE_ATTRIBUTE_REPARSE_POINT, FILE_ATTRIBUTE_TAG_INFO,
        FILE_BASIC_INFO, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_READ_ATTRIBUTES, FILE_READ_DATA, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
        FILE_TRAVERSE, FILE_TYPE_DISK, FILE_TYPE_REMOTE, OPEN_EXISTING, SYNCHRONIZE,
    };
    use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

    const DRIVE_FIXED: u32 = 3;
    const MAX_COMPONENT_UNITS: usize = 255;
    const WINDOWS_TICKS_PER_SECOND: u64 = 10_000_000;
    const WINDOWS_TO_UNIX_EPOCH_SECONDS: i64 = 11_644_473_600;
    pub(super) const PRODUCTION_FILE_SHARE: u32 =
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
    #[cfg(test)]
    pub(super) const WRITE_DENYING_FILE_SHARE: u32 = FILE_SHARE_READ | FILE_SHARE_DELETE;

    pub(super) fn hash(
        path: &Path,
        expected_size: Option<u64>,
        cancel: &Arc<AtomicBool>,
    ) -> Result<FileDigests, FileHashError> {
        hash_with_hook(path, expected_size, cancel, |_| {})
    }

    fn hash_with_hook(
        path: &Path,
        expected_size: Option<u64>,
        cancel: &Arc<AtomicBool>,
        hook: impl FnOnce(&Path),
    ) -> Result<FileDigests, FileHashError> {
        let opened = OpenedFile::open(path)?;
        let before = opened.before;
        if let Some(expected) = expected_size {
            if expected != before.size {
                return Err(FileHashError::Changed);
            }
        }
        hook(path);

        let (md5, sha256, total) =
            stream_digests(|buffer| read_handle(opened.file.raw(), buffer), cancel)?;
        if total != before.size || cancel.load(Ordering::SeqCst) {
            return Err(FileHashError::Changed);
        }
        opened.verify_unchanged()?;
        Ok(FileDigests {
            md5,
            sha256,
            size: total,
            mtime_sec: before.mtime_sec,
            mtime_nsec: before.mtime_nsec,
            ctime_sec: before.ctime_sec,
            ctime_nsec: before.ctime_nsec,
            file_dev: before.dev,
            file_ino: before.ino,
        })
    }

    pub(super) fn verify_identity(
        path: &Path,
        expected: &FileIdentity,
    ) -> Result<(), FileHashError> {
        let opened = OpenedFile::open(path)?;
        if opened.before != *expected {
            return Err(FileHashError::Changed);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn hash_with_hook_for_test(
        path: &Path,
        expected_size: Option<u64>,
        cancel: &Arc<AtomicBool>,
        hook: impl FnOnce(&Path),
    ) -> Result<FileDigests, FileHashError> {
        hash_with_hook(path, expected_size, cancel, hook)
    }

    #[cfg(test)]
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) struct ReadProgress {
        pub(super) read_count: u64,
        pub(super) chunk_len: usize,
        pub(super) total_read: u64,
    }

    #[cfg(test)]
    pub(super) fn hash_with_read_hook_for_test(
        path: &Path,
        expected_size: Option<u64>,
        cancel: &Arc<AtomicBool>,
        hook: impl FnOnce(&Path, ReadProgress),
    ) -> Result<FileDigests, FileHashError> {
        let opened = OpenedFile::open(path)?;
        let before = opened.before;
        if let Some(expected) = expected_size {
            if expected != before.size {
                return Err(FileHashError::Changed);
            }
        }
        let mut hook = Some(hook);
        let (md5, sha256, total) = stream_digests_with_observer(
            |buffer| read_handle(opened.file.raw(), buffer),
            cancel,
            |read_count, chunk_len, total_read| {
                if read_count != 1 {
                    return;
                }
                if let Some(hook) = hook.take() {
                    hook(
                        path,
                        ReadProgress {
                            read_count,
                            chunk_len,
                            total_read,
                        },
                    );
                }
            },
        )?;
        if total != before.size || cancel.load(Ordering::SeqCst) {
            return Err(FileHashError::Changed);
        }
        opened.verify_unchanged()?;
        Ok(FileDigests {
            md5,
            sha256,
            size: total,
            mtime_sec: before.mtime_sec,
            mtime_nsec: before.mtime_nsec,
            ctime_sec: before.ctime_sec,
            ctime_nsec: before.ctime_nsec,
            file_dev: before.dev,
            file_ino: before.ino,
        })
    }

    #[cfg(test)]
    pub(super) fn hash_with_read_hook_and_share_for_test(
        path: &Path,
        expected_size: Option<u64>,
        cancel: &Arc<AtomicBool>,
        file_share: u32,
        hook: impl FnOnce(&Path, ReadProgress),
    ) -> Result<FileDigests, FileHashError> {
        let opened = OpenedFile::open_with_share(path, file_share)?;
        let before = opened.before;
        if let Some(expected) = expected_size {
            if expected != before.size {
                return Err(FileHashError::Changed);
            }
        }
        let mut hook = Some(hook);
        let (md5, sha256, total) = stream_digests_with_observer(
            |buffer| read_handle(opened.file.raw(), buffer),
            cancel,
            |read_count, chunk_len, total_read| {
                if read_count != 1 {
                    return;
                }
                if let Some(hook) = hook.take() {
                    hook(
                        path,
                        ReadProgress {
                            read_count,
                            chunk_len,
                            total_read,
                        },
                    );
                }
            },
        )?;
        if total != before.size || cancel.load(Ordering::SeqCst) {
            return Err(FileHashError::Changed);
        }
        opened.verify_unchanged()?;
        Ok(FileDigests {
            md5,
            sha256,
            size: total,
            mtime_sec: before.mtime_sec,
            mtime_nsec: before.mtime_nsec,
            ctime_sec: before.ctime_sec,
            ctime_nsec: before.ctime_nsec,
            file_dev: before.dev,
            file_ino: before.ino,
        })
    }

    #[cfg(test)]
    pub(super) struct TestOpenedFile {
        opened: OpenedFile,
    }

    #[cfg(test)]
    impl TestOpenedFile {
        pub(super) fn open_with_share(
            path: &Path,
            share: u32,
        ) -> Result<Self, FileHashError> {
            Ok(Self {
                opened: OpenedFile::open_with_share(path, share)?,
            })
        }

        pub(super) fn read_some(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            read_handle(self.opened.file.raw(), buffer)
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct ObjectIdentity {
        volume: u64,
        index: u64,
    }

    struct OpenedFile {
        file: Handle,
        drive: char,
        names: Vec<Vec<u16>>,
        root_identity: ObjectIdentity,
        dir_identities: Vec<ObjectIdentity>,
        before: FileIdentity,
        _ancestors: Vec<Handle>,
    }

    impl OpenedFile {
        fn open(path: &Path) -> Result<Self, FileHashError> {
            Self::open_with_share(path, PRODUCTION_FILE_SHARE)
        }

        fn open_with_share(path: &Path, file_share: u32) -> Result<Self, FileHashError> {
            let (drive, names) = parse_local_path(path)?;
            let (root, root_info) = open_root(drive)?;
            let root_identity = object_identity(&root_info);
            let mut ancestors = vec![root];
            let mut dir_identities = Vec::new();
            for name in &names[..names.len() - 1] {
                let parent = ancestors.last().ok_or(FileHashError::InvalidPath)?.raw();
                let (handle, info) = open_component(parent, name, true, PRODUCTION_FILE_SHARE)?;
                if info.dwVolumeSerialNumber as u64 != root_identity.volume {
                    return Err(FileHashError::NonLocal);
                }
                dir_identities.push(object_identity(&info));
                ancestors.push(handle);
            }
            let parent = ancestors.last().ok_or(FileHashError::InvalidPath)?.raw();
            let last = names.last().ok_or(FileHashError::InvalidPath)?;
            let (file, info) = open_component(parent, last, false, file_share)?;
            if info.dwVolumeSerialNumber as u64 != root_identity.volume {
                return Err(FileHashError::NonLocal);
            }
            let before = identity_from_info(file.raw(), &info)?;
            Ok(Self {
                file,
                drive,
                names,
                root_identity,
                dir_identities,
                before,
                _ancestors: ancestors,
            })
        }

        fn verify_unchanged(&self) -> Result<(), FileHashError> {
            let after_info = query_info(self.file.raw()).map_err(|_| FileHashError::Changed)?;
            if verify_object(self.file.raw(), &after_info, false).is_err() {
                return Err(FileHashError::Changed);
            }
            if identity_from_info(self.file.raw(), &after_info)? != self.before {
                return Err(FileHashError::Changed);
            }

            // Re-walk the exact path from a freshly opened drive root. Every
            // retained original handle remains open, but this second walk is
            // what proves that the path still resolves to the same root,
            // ancestors, and final file object.
            let (fresh_root, fresh_root_info) =
                open_root(self.drive).map_err(|_| FileHashError::Changed)?;
            if object_identity(&fresh_root_info) != self.root_identity {
                return Err(FileHashError::Changed);
            }
            let mut parent = fresh_root;
            for (index, name) in self.names[..self.names.len() - 1].iter().enumerate() {
                let (handle, info) = open_component(parent.raw(), name, true, PRODUCTION_FILE_SHARE)
                    .map_err(|_| FileHashError::Changed)?;
                if object_identity(&info) != self.dir_identities[index] {
                    return Err(FileHashError::Changed);
                }
                parent = handle;
            }
            let last = self.names.last().ok_or(FileHashError::Changed)?;
            let (final_handle, final_info) =
                open_component(parent.raw(), last, false, PRODUCTION_FILE_SHARE)
                    .map_err(|_| FileHashError::Changed)?;
            if identity_from_info(final_handle.raw(), &final_info)? != self.before {
                return Err(FileHashError::Changed);
            }
            Ok(())
        }
    }

    struct Handle {
        raw: HANDLE,
    }

    impl Handle {
        fn raw(&self) -> HANDLE {
            self.raw
        }
    }

    impl Drop for Handle {
        fn drop(&mut self) {
            if !self.raw.is_null() && self.raw != INVALID_HANDLE_VALUE {
                // SAFETY: this handle was returned by CreateFileW or
                // NtCreateFile and is owned exclusively by this object.
                unsafe {
                    CloseHandle(self.raw);
                }
            }
        }
    }

    fn parse_local_path(path: &Path) -> Result<(char, Vec<Vec<u16>>), FileHashError> {
        let mut components = path.components();
        let drive = match components.next() {
            Some(Component::Prefix(prefix)) => match prefix.kind() {
                Prefix::Disk(letter) => letter,
                Prefix::UNC(_, _) | Prefix::VerbatimUNC(_, _) | Prefix::DeviceNS(_) => {
                    return Err(FileHashError::NonLocal)
                }
                _ => return Err(FileHashError::InvalidPath),
            },
            _ => return Err(FileHashError::InvalidPath),
        };
        if !drive.is_ascii_alphabetic() {
            return Err(FileHashError::InvalidPath);
        }
        let drive = char::from(drive).to_ascii_uppercase();
        if !matches!(components.next(), Some(Component::RootDir)) {
            return Err(FileHashError::InvalidPath);
        }
        let mut names = Vec::new();
        for component in components {
            match component {
                Component::Normal(part) => names.push(validate_component(part)?),
                _ => return Err(FileHashError::InvalidPath),
            }
        }
        if names.is_empty() {
            return Err(FileHashError::InvalidPath);
        }
        Ok((drive, names))
    }

    fn validate_component(part: &OsStr) -> Result<Vec<u16>, FileHashError> {
        let wide: Vec<u16> = part.encode_wide().collect();
        if wide.is_empty() || wide.len() > MAX_COMPONENT_UNITS {
            return Err(FileHashError::InvalidPath);
        }
        for &unit in &wide {
            if unit == 0 || unit < 0x20 || unit == 0x7f {
                return Err(FileHashError::InvalidPath);
            }
            // / \ : * ? " < > | are not valid in a normal Win32 file name.
            if matches!(
                unit,
                0x2f | 0x5c | 0x3a | 0x2a | 0x3f | 0x22 | 0x3c | 0x3e | 0x7c
            ) {
                return Err(FileHashError::InvalidPath);
            }
        }
        if matches!(wide.last().copied(), Some(0x2e | 0x20)) {
            return Err(FileHashError::InvalidPath);
        }

        let base_end = wide
            .iter()
            .position(|&unit| unit == 0x2e)
            .unwrap_or(wide.len());
        let mut base = &wide[..base_end];
        while matches!(base.last().copied(), Some(0x20)) {
            base = &base[..base.len() - 1];
        }
        if !base.is_empty() && base.iter().all(|&unit| unit <= 0x7f) {
            let mut ascii = String::with_capacity(base.len());
            for &unit in base {
                ascii.push((unit as u8).to_ascii_uppercase() as char);
            }
            let reserved = matches!(
                ascii.as_str(),
                "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$" | "CLOCK$"
            ) || matches!(
                ascii.as_str(),
                "COM1" | "COM2" | "COM3" | "COM4" | "COM5" | "COM6" | "COM7" | "COM8" | "COM9"
            ) || matches!(
                ascii.as_str(),
                "LPT1" | "LPT2" | "LPT3" | "LPT4" | "LPT5" | "LPT6" | "LPT7" | "LPT8" | "LPT9"
            );
            if reserved {
                return Err(FileHashError::InvalidPath);
            }
        }
        Ok(wide)
    }

    fn open_root(drive: char) -> Result<(Handle, BY_HANDLE_FILE_INFORMATION), FileHashError> {
        let root = [drive as u16, ':' as u16, '\\' as u16, 0];
        // SAFETY: `root` is a NUL-terminated UTF-16 drive-root string that
        // outlives the call and is not retained by the operating system.
        let drive_type = unsafe { GetDriveTypeW(root.as_ptr()) };
        if drive_type != DRIVE_FIXED {
            return Err(FileHashError::NonLocal);
        }
        // SAFETY: the path is NUL-terminated and the optional arguments are
        // null. The returned handle is checked before it is wrapped.
        let raw = unsafe {
            CreateFileW(
                root.as_ptr(),
                FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        let handle = checked_handle(raw)?;
        let info = query_info(handle.raw())?;
        verify_object(handle.raw(), &info, true)?;
        Ok((handle, info))
    }

    fn open_component(
        parent: HANDLE,
        name: &[u16],
        directory: bool,
        share: u32,
    ) -> Result<(Handle, BY_HANDLE_FILE_INFORMATION), FileHashError> {
        if name.is_empty() || name.len() > MAX_COMPONENT_UNITS {
            return Err(FileHashError::InvalidPath);
        }
        let length = name
            .len()
            .checked_mul(2)
            .and_then(|bytes| u16::try_from(bytes).ok())
            .ok_or(FileHashError::InvalidPath)?;
        let mut buffer = name.to_vec();
        let unicode = UNICODE_STRING {
            Length: length,
            MaximumLength: length,
            Buffer: buffer.as_mut_ptr(),
        };
        let attributes = OBJECT_ATTRIBUTES {
            Length: std::mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
            RootDirectory: parent,
            ObjectName: &unicode,
            Attributes: OBJ_CASE_INSENSITIVE,
            SecurityDescriptor: null(),
            SecurityQualityOfService: null(),
        };
        let (access, options) = if directory {
            // Do not combine FILE_DIRECTORY_FILE with FILE_OPEN_REPARSE_POINT:
            // the documented compatible-option list does not cover that pair.
            // Open without a directory-only flag, then verify the attributes.
            (
                FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
            )
        } else {
            (
                FILE_READ_DATA | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                FILE_NON_DIRECTORY_FILE
                    | FILE_OPEN_REPARSE_POINT
                    | FILE_SEQUENTIAL_ONLY
                    | FILE_SYNCHRONOUS_IO_NONALERT,
            )
        };
        let mut raw: HANDLE = INVALID_HANDLE_VALUE;
        let mut io_status = IO_STATUS_BLOCK::default();
        // SAFETY: all pointers refer to live stack values for the duration of
        // the call. The root handle is owned by the caller and remains valid.
        let status = unsafe {
            NtCreateFile(
                &mut raw,
                access,
                &attributes,
                &mut io_status,
                null(),
                FILE_ATTRIBUTE_NORMAL,
                share,
                FILE_OPEN,
                options,
                null(),
                0,
            )
        };
        if !nt_success(status) {
            return Err(map_status(status));
        }
        let handle = checked_handle(raw)?;
        let info = query_info(handle.raw())?;
        verify_object(handle.raw(), &info, directory)?;
        Ok((handle, info))
    }

    fn checked_handle(raw: HANDLE) -> Result<Handle, FileHashError> {
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return Err(FileHashError::Io);
        }
        Ok(Handle { raw })
    }

    fn read_handle(handle: HANDLE, buffer: &mut [u8]) -> std::io::Result<usize> {
        let requested = buffer.len().min(u32::MAX as usize) as u32;
        let mut read = 0u32;
        // SAFETY: the buffer is writable for `requested` bytes, the handle was
        // opened for synchronous FILE_READ_DATA, and the overlap pointer is
        // null because synchronous I/O does not use OVERLAPPED.
        let ok = unsafe {
            ReadFile(
                handle,
                buffer.as_mut_ptr(),
                requested,
                &mut read,
                null_mut(),
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(read as usize)
    }

    fn query_info(handle: HANDLE) -> Result<BY_HANDLE_FILE_INFORMATION, FileHashError> {
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        // SAFETY: `info` is a valid writable structure for this query.
        if unsafe { GetFileInformationByHandle(handle, &mut info) } == 0 {
            return Err(FileHashError::Io);
        }
        Ok(info)
    }

    fn query_basic_info(handle: HANDLE) -> Result<FILE_BASIC_INFO, FileHashError> {
        let mut info = FILE_BASIC_INFO::default();
        // SAFETY: `info` is a valid writable structure for this query.
        let ok = unsafe {
            GetFileInformationByHandleEx(
                handle,
                FileBasicInfo,
                &mut info as *mut FILE_BASIC_INFO as *mut core::ffi::c_void,
                std::mem::size_of::<FILE_BASIC_INFO>() as u32,
            )
        };
        if ok == 0 {
            return Err(FileHashError::Io);
        }
        Ok(info)
    }

    fn query_attribute_tag(handle: HANDLE) -> Result<FILE_ATTRIBUTE_TAG_INFO, FileHashError> {
        let mut tag = FILE_ATTRIBUTE_TAG_INFO::default();
        // SAFETY: `tag` is writable for exactly its own size.
        let ok = unsafe {
            GetFileInformationByHandleEx(
                handle,
                FileAttributeTagInfo,
                &mut tag as *mut FILE_ATTRIBUTE_TAG_INFO as *mut core::ffi::c_void,
                std::mem::size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
            )
        };
        if ok == 0 {
            return Err(FileHashError::Io);
        }
        Ok(tag)
    }

    fn verify_object(
        handle: HANDLE,
        info: &BY_HANDLE_FILE_INFORMATION,
        expect_directory: bool,
    ) -> Result<(), FileHashError> {
        if info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(FileHashError::Symlink);
        }
        let tag = query_attribute_tag(handle)?;
        if tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 || tag.ReparseTag != 0 {
            return Err(FileHashError::Symlink);
        }
        if info.dwFileAttributes & FILE_ATTRIBUTE_DEVICE != 0 {
            return Err(FileHashError::NotRegular);
        }
        let nonlocal = FILE_ATTRIBUTE_OFFLINE
            | FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS
            | FILE_ATTRIBUTE_RECALL_ON_OPEN;
        if info.dwFileAttributes & nonlocal != 0 {
            return Err(FileHashError::NonLocal);
        }
        let is_directory = info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0;
        if is_directory != expect_directory {
            return Err(FileHashError::NotRegular);
        }
        // SAFETY: the handle is a valid file-object handle.
        let file_type = unsafe { GetFileType(handle) };
        if file_type & FILE_TYPE_REMOTE != 0 {
            return Err(FileHashError::NonLocal);
        }
        if file_type != FILE_TYPE_DISK {
            return Err(FileHashError::NotRegular);
        }
        Ok(())
    }

    fn object_identity(info: &BY_HANDLE_FILE_INFORMATION) -> ObjectIdentity {
        ObjectIdentity {
            volume: info.dwVolumeSerialNumber as u64,
            index: ((info.nFileIndexHigh as u64) << 32) | info.nFileIndexLow as u64,
        }
    }

    fn identity_from_info(
        handle: HANDLE,
        info: &BY_HANDLE_FILE_INFORMATION,
    ) -> Result<FileIdentity, FileHashError> {
        let ticks = ((info.ftLastWriteTime.dwHighDateTime as u64) << 32)
            | info.ftLastWriteTime.dwLowDateTime as u64;
        let seconds = ticks / WINDOWS_TICKS_PER_SECOND;
        let nanos = (ticks % WINDOWS_TICKS_PER_SECOND) * 100;
        let identity = object_identity(info);
        // FILE_BASIC_INFO exposes the NTFS change time, which catches an
        // ordinary content rewrite even when the caller restores last-write
        // time. It is best-effort, not a cryptographic immutability proof.
        let basic = query_basic_info(handle)?;
        let change_ticks = basic.ChangeTime.max(0) as u64;
        let change_seconds = change_ticks / WINDOWS_TICKS_PER_SECOND;
        let change_nanos = (change_ticks % WINDOWS_TICKS_PER_SECOND) * 100;
        Ok(FileIdentity {
            dev: identity.volume,
            ino: identity.index,
            size: ((info.nFileSizeHigh as u64) << 32) | info.nFileSizeLow as u64,
            mtime_sec: seconds as i64 - WINDOWS_TO_UNIX_EPOCH_SECONDS,
            mtime_nsec: nanos as i64,
            ctime_sec: change_seconds as i64 - WINDOWS_TO_UNIX_EPOCH_SECONDS,
            ctime_nsec: change_nanos as i64,
        })
    }

    fn nt_success(status: NTSTATUS) -> bool {
        status >= 0
    }

    fn map_status(status: NTSTATUS) -> FileHashError {
        match status {
            STATUS_OBJECT_NAME_NOT_FOUND | STATUS_OBJECT_PATH_NOT_FOUND | STATUS_DELETE_PENDING => {
                FileHashError::Missing
            }
            STATUS_REPARSE
            | STATUS_REPARSE_OBJECT
            | STATUS_REPARSE_POINT_ENCOUNTERED
            | STATUS_REPARSE_POINT_NOT_RESOLVED
            | STATUS_IO_REPARSE_TAG_INVALID
            | STATUS_IO_REPARSE_TAG_MISMATCH
            | STATUS_IO_REPARSE_TAG_NOT_HANDLED => FileHashError::Symlink,
            STATUS_OBJECT_NAME_INVALID
            | STATUS_OBJECT_PATH_SYNTAX_BAD
            | STATUS_INVALID_PARAMETER => FileHashError::InvalidPath,
            STATUS_NOT_A_DIRECTORY | STATUS_FILE_IS_A_DIRECTORY => FileHashError::NotRegular,
            _ => FileHashError::Io,
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn parse_local_path_returns_uppercase_ascii_drive_char() {
            let (drive, names) =
                parse_local_path(Path::new(r"c:\Windows\win.ini")).expect("local drive path");
            assert_eq!(drive, 'C');
            assert_eq!(names.len(), 2);
            assert_eq!(
                parse_local_path(Path::new(r"Z:\temp\file.bin"))
                    .expect("local drive path")
                    .0,
                'Z'
            );
        }
    }
}

// ---------------------------------------------------------------------------
// MD5 (RFC 1321). Implemented locally so the only crypto dependency added is
// the already-vendored SHA-256 crate.
// ---------------------------------------------------------------------------

struct Md5 {
    state: [u32; 4],
    length: u64,
    buffer: [u8; 64],
    buffer_len: usize,
}

impl Md5 {
    fn new() -> Self {
        Self {
            state: [0x6745_2301, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476],
            length: 0,
            buffer: [0u8; 64],
            buffer_len: 0,
        }
    }

    fn update(&mut self, mut input: &[u8]) {
        self.length = self.length.wrapping_add(input.len() as u64);
        if self.buffer_len > 0 {
            let take = (64 - self.buffer_len).min(input.len());
            self.buffer[self.buffer_len..self.buffer_len + take].copy_from_slice(&input[..take]);
            self.buffer_len += take;
            input = &input[take..];
            if self.buffer_len == 64 {
                let block = self.buffer;
                self.compress(&block);
                self.buffer_len = 0;
            }
        }
        while input.len() >= 64 {
            let mut block = [0u8; 64];
            block.copy_from_slice(&input[..64]);
            self.compress(&block);
            input = &input[64..];
        }
        if !input.is_empty() {
            self.buffer[..input.len()].copy_from_slice(input);
            self.buffer_len = input.len();
        }
    }

    fn finish_hex(mut self) -> String {
        let bit_len = self.length.wrapping_mul(8);
        self.update(&[0x80]);
        while self.buffer_len != 56 {
            self.update(&[0]);
        }
        self.update(&bit_len.to_le_bytes());
        debug_assert_eq!(self.buffer_len, 0);
        let mut out = String::with_capacity(32);
        for word in self.state {
            for byte in word.to_le_bytes() {
                out.push_str(&format!("{byte:02x}"));
            }
        }
        out
    }

    fn compress(&mut self, block: &[u8; 64]) {
        const S: [u32; 64] = [
            7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20,
            5, 9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
            6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
        ];
        const K: [u32; 64] = [
            0xd76a_a478,
            0xe8c7_b756,
            0x2420_70db,
            0xc1bd_ceee,
            0xf57c_0faf,
            0x4787_c62a,
            0xa830_4613,
            0xfd46_9501,
            0x6980_98d8,
            0x8b44_f7af,
            0xffff_5bb1,
            0x895c_d7be,
            0x6b90_1122,
            0xfd98_7193,
            0xa679_438e,
            0x49b4_0821,
            0xf61e_2562,
            0xc040_b340,
            0x265e_5a51,
            0xe9b6_c7aa,
            0xd62f_105d,
            0x0244_1453,
            0xd8a1_e681,
            0xe7d3_fbc8,
            0x21e1_cde6,
            0xc337_07d6,
            0xf4d5_0d87,
            0x455a_14ed,
            0xa9e3_e905,
            0xfcef_a3f8,
            0x676f_02d9,
            0x8d2a_4c8a,
            0xfffa_3942,
            0x8771_f681,
            0x6d9d_6122,
            0xfde5_380c,
            0xa4be_ea44,
            0x4bde_cfa9,
            0xf6bb_4b60,
            0xbebf_bc70,
            0x289b_7ec6,
            0xeaa1_27fa,
            0xd4ef_3085,
            0x0488_1d05,
            0xd9d4_d039,
            0xe6db_99e5,
            0x1fa2_7cf8,
            0xc4ac_5665,
            0xf429_2244,
            0x432a_ff97,
            0xab94_23a7,
            0xfc93_a039,
            0x655b_59c3,
            0x8f0c_cc92,
            0xffef_f47d,
            0x8584_5dd1,
            0x6fa8_7e4f,
            0xfe2c_e6e0,
            0xa301_4314,
            0x4e08_11a1,
            0xf753_7e82,
            0xbd3a_f235,
            0x2ad7_d2bb,
            0xeb86_d391,
        ];
        let mut m = [0u32; 16];
        for (index, chunk) in block.as_chunks::<4>().0.iter().enumerate() {
            m[index] = u32::from_le_bytes(*chunk);
        }
        let [mut a, mut b, mut c, mut d] = self.state;
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | (!b & d), i),
                16..=31 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let next = a.wrapping_add(f).wrapping_add(K[i]).wrapping_add(m[g]);
            a = d;
            d = c;
            c = b;
            b = b.wrapping_add(next.rotate_left(S[i]));
        }
        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicU64;

    #[cfg(windows)]
    use std::io::Write as _;
    #[cfg(windows)]
    use std::os::windows::io::AsRawHandle;
    #[cfg(windows)]
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE};
    #[cfg(windows)]
    use windows_sys::Win32::System::Memory::{
        CreateFileMappingW, FlushViewOfFile, MapViewOfFile, UnmapViewOfFile, FILE_MAP_WRITE,
        PAGE_READWRITE,
    };

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "surge-file-hash-{tag}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn remove_all_best_effort(path: &std::path::Path) {
        if path.symlink_metadata().is_ok() {
            if path.is_dir() && !path.is_symlink() {
                let _ = std::fs::remove_dir_all(path);
            } else {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    fn cancel() -> Arc<AtomicBool> {
        Arc::new(AtomicBool::new(false))
    }

    #[cfg(windows)]
    fn windows_link_error_is_privilege(error: &std::io::Error) -> bool {
        matches!(error.raw_os_error(), Some(5) | Some(1314))
            || error.kind() == std::io::ErrorKind::PermissionDenied
    }

    #[cfg(windows)]
    fn windows_rename_denied_by_open_handle(error: &std::io::Error) -> bool {
        // ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION, ERROR_LOCK_VIOLATION.
        matches!(error.raw_os_error(), Some(5) | Some(32) | Some(33))
            || error.kind() == std::io::ErrorKind::PermissionDenied
    }

    #[cfg(windows)]
    fn windows_symlink_or_skip(
        link: &std::path::Path,
        target: &std::path::Path,
        directory: bool,
    ) -> bool {
        let result = if directory {
            std::os::windows::fs::symlink_dir(target, link)
        } else {
            std::os::windows::fs::symlink_file(target, link)
        };
        match result {
            Ok(()) => true,
            Err(error) if windows_link_error_is_privilege(&error) => {
                eprintln!(
                    "skipping Windows {} symlink test: creation privilege unavailable ({error})",
                    if directory { "directory" } else { "file" }
                );
                false
            }
            Err(error) => panic!("create Windows test symlink failed: {error}"),
        }
    }

    #[cfg(windows)]
    fn windows_junction_or_skip(link: &std::path::Path, target: &std::path::Path) -> bool {
        use std::process::Command;
        let output = match Command::new("cmd")
            .args(["/C", "mklink", "/J"])
            .arg(link)
            .arg(target)
            .output()
        {
            Ok(output) => output,
            Err(error) => {
                eprintln!("skipping Windows junction test: could not run mklink ({error})");
                return false;
            }
        };
        if output.status.success() {
            return true;
        }
        let detail = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let lower = detail.to_ascii_lowercase();
        if lower.contains("privilege")
            || lower.contains("access is denied")
            || lower.contains("administrator")
        {
            eprintln!(
                "skipping Windows junction test: mklink /J lacks creation privilege ({}): {}",
                output.status,
                detail.trim()
            );
            return false;
        }
        panic!(
            "create Windows test junction failed ({}): {}",
            output.status,
            detail.trim()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn known_vectors_and_zero_file() {
        let root = temp_dir("vectors");
        let abc = root.join("abc.bin");
        std::fs::write(&abc, b"abc").expect("write abc");
        let digests = hash_file(&abc.to_string_lossy(), Some(3), &cancel()).expect("hash abc");
        assert_eq!(digests.md5, "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            digests.sha256,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );

        let empty = root.join("empty.bin");
        std::fs::write(&empty, b"").expect("write empty");
        let digests = hash_file(&empty.to_string_lossy(), Some(0), &cancel()).expect("hash empty");
        assert_eq!(digests.md5, "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(
            digests.sha256,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(digests.size, 0);
        remove_all_best_effort(&root);
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn multi_buffer_file_is_hashed_in_one_pass() {
        let root = temp_dir("multi-buffer");
        let file = root.join("pattern.bin");
        let data: Vec<u8> = (0u8..=255).cycle().take(262_144).collect();
        std::fs::write(&file, &data).expect("write pattern");
        let digests = hash_file(&file.to_string_lossy(), Some(262_144), &cancel())
            .expect("hash multi-buffer file");
        assert_eq!(digests.md5, "d19215b1d714757e1fdb0060c52fd4c8");
        assert_eq!(
            digests.sha256,
            "2312394bd99545d9de131c24efb781e765ac1aec243f2ed9347597a793a415e9"
        );
        assert_eq!(digests.size, 262_144);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unsafe_paths_fail_closed() {
        let root = temp_dir("unsafe");
        let file = root.join("real.bin");
        std::fs::write(&file, b"data").expect("write file");
        let directory = root.join("dir.bin");
        std::fs::create_dir(&directory).expect("create dir");
        let missing = root.join("missing.bin");

        assert_eq!(
            hash_file("relative/file.bin", None, &cancel()),
            Err(FileHashError::InvalidPath)
        );
        assert_eq!(
            hash_file(&directory.to_string_lossy(), None, &cancel()),
            Err(FileHashError::NotRegular)
        );
        assert_eq!(
            hash_file(&missing.to_string_lossy(), None, &cancel()),
            Err(FileHashError::Missing)
        );

        #[cfg(unix)]
        {
            let file_link = root.join("file-link.bin");
            std::os::unix::fs::symlink(&file, &file_link).expect("file symlink");
            assert_eq!(
                hash_file(&file_link.to_string_lossy(), None, &cancel()),
                Err(FileHashError::Symlink)
            );
            let parent_link = root.join("parent-link");
            std::os::unix::fs::symlink(&root, &parent_link).expect("parent symlink");
            assert_eq!(
                hash_file(
                    &parent_link.join("real.bin").to_string_lossy(),
                    None,
                    &cancel()
                ),
                Err(FileHashError::Symlink)
            );
        }
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn detects_same_size_modification_and_replacement() {
        let root = temp_dir("race");
        let file = root.join("live.bin");
        let data = vec![b'a'; 1_048_576];
        std::fs::write(&file, &data).expect("write live file");

        let result = hash_file_with_hook(
            &file.to_string_lossy(),
            Some(data.len() as u64),
            &cancel(),
            |path| {
                let mut changed = std::fs::read(path).expect("read before modification");
                changed[1234] = b'b';
                std::fs::write(path, changed).expect("modify in place");
            },
        );
        assert_eq!(result, Err(FileHashError::Changed));

        std::fs::write(&file, &data).expect("reset file");
        let replacement = root.join("replacement.bin");
        std::fs::write(&replacement, vec![b'c'; data.len()]).expect("write replacement");
        let result = hash_file_with_hook(
            &file.to_string_lossy(),
            Some(data.len() as u64),
            &cancel(),
            |path| {
                std::fs::rename(&replacement, path).expect("replace path");
            },
        );
        assert_eq!(result, Err(FileHashError::Changed));
        remove_all_best_effort(&root);
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn detects_same_size_rewrite_with_restored_mtime() {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt as _;

        let root = temp_dir("rewrite-ctime");
        let file = root.join("live.bin");
        std::fs::write(&file, b"abc").expect("write live file");
        let digests = hash_file(&file.to_string_lossy(), Some(3), &cancel()).expect("hash abc");
        let expected = FileIdentity {
            dev: digests.file_dev,
            ino: digests.file_ino,
            size: digests.size,
            mtime_sec: digests.mtime_sec,
            mtime_nsec: digests.mtime_nsec,
            ctime_sec: digests.ctime_sec,
            ctime_nsec: digests.ctime_nsec,
        };

        std::fs::write(&file, b"xyz").expect("rewrite same-size content");
        let path = CString::new(file.as_os_str().as_bytes()).expect("path");
        let times = [
            libc::timespec {
                tv_sec: 0,
                tv_nsec: libc::UTIME_OMIT,
            },
            libc::timespec {
                tv_sec: digests.mtime_sec as _,
                tv_nsec: digests.mtime_nsec as _,
            },
        ];
        let restored = unsafe { libc::utimensat(libc::AT_FDCWD, path.as_ptr(), times.as_ptr(), 0) };
        assert_eq!(restored, 0, "restore mtime for the regression");

        assert_eq!(
            verify_file_identity(&file.to_string_lossy(), &expected),
            Err(FileHashError::Changed),
            "a same-size rewrite with a restored mtime must still fail identity verification"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn detects_replaced_ancestor_even_when_final_inode_is_hard_linked() {
        let root = temp_dir("ancestor-race");
        let ancestor = root.join("ancestor");
        std::fs::create_dir(&ancestor).expect("create ancestor");
        let file = ancestor.join("live.bin");
        let data = vec![b'a'; 4096];
        std::fs::write(&file, &data).expect("write live file");
        let moved = root.join("ancestor-old");
        let replacement_dir = root.join("ancestor-new");

        let result = hash_file_with_hook(
            &file.to_string_lossy(),
            Some(data.len() as u64),
            &cancel(),
            |path| {
                std::fs::rename(&ancestor, &moved).expect("rename ancestor");
                std::fs::create_dir(&replacement_dir).expect("create replacement ancestor");
                std::fs::hard_link(moved.join("live.bin"), replacement_dir.join("live.bin"))
                    .expect("hard-link the same inode into the replacement path");
                std::fs::rename(&replacement_dir, &ancestor).expect("restore ancestor path");
                assert_eq!(
                    path,
                    ancestor.join("live.bin").as_path(),
                    "the hook must still target the original path"
                );
            },
        );
        assert_eq!(
            result,
            Err(FileHashError::Changed),
            "a replaced ancestor must fail even when the final inode is unchanged"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(windows)]
    #[test]
    fn windows_known_vectors_empty_and_multibuffer() {
        let root = temp_dir("windows-vectors");
        let abc = root.join("abc.bin");
        std::fs::write(&abc, b"abc").expect("write abc");
        let digests =
            hash_file(&abc.to_string_lossy(), Some(3), &cancel()).expect("hash abc on Windows");
        assert_eq!(digests.md5, "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            digests.sha256,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );

        let empty = root.join("empty.bin");
        std::fs::write(&empty, b"").expect("write empty");
        let digests =
            hash_file(&empty.to_string_lossy(), Some(0), &cancel()).expect("hash empty on Windows");
        assert_eq!(digests.md5, "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(
            digests.sha256,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(digests.size, 0);

        let file = root.join("pattern.bin");
        let data: Vec<u8> = (0u8..=255).cycle().take(262_144).collect();
        std::fs::write(&file, &data).expect("write pattern");
        let digests = hash_file(&file.to_string_lossy(), Some(262_144), &cancel())
            .expect("hash multi-buffer file on Windows");
        assert_eq!(digests.md5, "d19215b1d714757e1fdb0060c52fd4c8");
        assert_eq!(
            digests.sha256,
            "2312394bd99545d9de131c24efb781e765ac1aec243f2ed9347597a793a415e9"
        );
        assert_eq!(digests.size, 262_144);
        remove_all_best_effort(&root);
    }

    #[cfg(windows)]
    #[test]
    fn windows_regular_nested_path_identity_and_descriptor_stability() {
        let root = temp_dir("windows-regular");
        let nested = root.join("one").join("two");
        std::fs::create_dir_all(&nested).expect("create nested dirs");
        let file = nested.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let digests = hash_file(&file.to_string_lossy(), Some(3), &cancel())
            .expect("hash regular nested file on Windows");
        assert_eq!(digests.size, 3);
        assert_eq!(digests.md5, "900150983cd24fb0d6963f7d28e17f72");

        let expected = FileIdentity {
            dev: digests.file_dev,
            ino: digests.file_ino,
            size: digests.size,
            mtime_sec: digests.mtime_sec,
            mtime_nsec: digests.mtime_nsec,
            ctime_sec: digests.ctime_sec,
            ctime_nsec: digests.ctime_nsec,
        };
        verify_file_identity(&file.to_string_lossy(), &expected)
            .expect("same open file identity must verify");

        let replacement = root.join("replacement.bin");
        std::fs::write(&replacement, b"abc").expect("write replacement");
        std::fs::remove_file(&file).expect("remove original file");
        std::fs::rename(&replacement, &file).expect("replace file path");
        assert_eq!(
            verify_file_identity(&file.to_string_lossy(), &expected),
            Err(FileHashError::Changed),
            "a new file object at the same path must not inherit the old identity"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(windows)]
    #[test]
    fn windows_rejects_nonlocal_and_dangerous_namespaces() {
        assert_eq!(
            hash_file(r"\\server\share\alpha.bin", None, &cancel()),
            Err(FileHashError::NonLocal)
        );
        assert_eq!(
            hash_file(r"\\?\UNC\server\share\alpha.bin", None, &cancel()),
            Err(FileHashError::NonLocal)
        );
        assert!(matches!(
            hash_file(r"\\.\C:\Windows\win.ini", None, &cancel()),
            Err(FileHashError::NonLocal) | Err(FileHashError::InvalidPath)
        ));
        assert_eq!(
            hash_file(r"\\?\C:\Windows\win.ini", None, &cancel()),
            Err(FileHashError::InvalidPath)
        );
        assert_eq!(
            hash_file(r"C:relative.bin", None, &cancel()),
            Err(FileHashError::InvalidPath)
        );

        let root = temp_dir("windows-names");
        assert_eq!(
            hash_file(&root.join("CON").to_string_lossy(), None, &cancel()),
            Err(FileHashError::InvalidPath)
        );
        assert_eq!(
            hash_file(
                &root.join("file.bin:stream").to_string_lossy(),
                None,
                &cancel()
            ),
            Err(FileHashError::InvalidPath)
        );
        assert_eq!(
            hash_file(&root.join("trailing.").to_string_lossy(), None, &cancel()),
            Err(FileHashError::InvalidPath)
        );
        remove_all_best_effort(&root);
    }

    #[cfg(windows)]
    #[test]
    fn windows_rejects_symlinks_junctions_and_reparse_ancestors() {
        let root = temp_dir("windows-links");
        let target_dir = root.join("target");
        std::fs::create_dir(&target_dir).expect("create target dir");
        let target_file = target_dir.join("payload.bin");
        std::fs::write(&target_file, b"abc").expect("write payload");

        let file_link = root.join("file-link.bin");
        if windows_symlink_or_skip(&file_link, &target_file, false) {
            assert_eq!(
                hash_file(&file_link.to_string_lossy(), None, &cancel()),
                Err(FileHashError::Symlink)
            );
            let _ = std::fs::remove_file(&file_link);
        }

        let dir_link = root.join("dir-link");
        if windows_symlink_or_skip(&dir_link, &target_dir, true) {
            assert_eq!(
                hash_file(
                    &dir_link.join("payload.bin").to_string_lossy(),
                    None,
                    &cancel()
                ),
                Err(FileHashError::Symlink)
            );
            let _ = std::fs::remove_dir(&dir_link);
        }

        let junction = root.join("junction");
        if windows_junction_or_skip(&junction, &target_dir) {
            assert_eq!(
                hash_file(
                    &junction.join("payload.bin").to_string_lossy(),
                    None,
                    &cancel()
                ),
                Err(FileHashError::Symlink)
            );
            let _ = std::fs::remove_dir(&junction);
        }
        remove_all_best_effort(&root);
    }

    #[cfg(windows)]
    #[test]
    fn windows_detects_replaced_ancestor_with_hard_linked_final_file() {
        let root = temp_dir("windows-ancestor-race");
        let ancestor = root.join("ancestor");
        std::fs::create_dir(&ancestor).expect("create ancestor");
        let file = ancestor.join("live.bin");
        let data = vec![b'a'; 4096];
        std::fs::write(&file, &data).expect("write live file");
        let moved = root.join("ancestor-old");

        let mut replaced_during_hash = false;
        let result = hash_file_with_hook(
            &file.to_string_lossy(),
            Some(data.len() as u64),
            &cancel(),
            |observed| {
                assert_eq!(observed, file.as_path());
                match std::fs::rename(&ancestor, &moved) {
                    Ok(()) => {
                        std::fs::create_dir(&ancestor).expect("create replacement ancestor");
                        std::fs::hard_link(moved.join("live.bin"), ancestor.join("live.bin"))
                            .expect("hard-link the same file into the replacement ancestor");
                        replaced_during_hash = true;
                    }
                    Err(error) if windows_rename_denied_by_open_handle(&error) => {
                        eprintln!(
                            "rename of the open Windows ancestor was denied ({error}); \
                             verifying the open handles are what pin it"
                        );
                    }
                    Err(error) => panic!(
                        "rename ancestor failed unexpectedly while hash handles were open: \
                         {error} (os error {:?})",
                        error.raw_os_error()
                    ),
                }
            },
        );

        if replaced_during_hash {
            assert_eq!(
                result,
                Err(FileHashError::Changed),
                "a replaced Windows ancestor must fail even when the final file object is unchanged"
            );
        } else {
            let digests = result
                .expect("hash must succeed when Windows denied renaming the still-open ancestor");
            assert_eq!(digests.size, data.len() as u64);
            std::fs::rename(&ancestor, &moved).expect(
                "the ancestor must be renameable after all hash handles close; otherwise the \
                 earlier denial was not caused by those handles",
            );
        }
        remove_all_best_effort(&root);
    }

    #[cfg(windows)]
    #[test]
    fn windows_detects_mutation_and_replacement_during_hash() {
        let root = temp_dir("windows-race");
        let file = root.join("live.bin");
        let data = vec![b'a'; 1_048_576];
        std::fs::write(&file, &data).expect("write live file");

        let result = hash_file_with_hook(
            &file.to_string_lossy(),
            Some(data.len() as u64),
            &cancel(),
            |path| {
                let mut changed = std::fs::read(path).expect("read before modification");
                changed[1234] = b'b';
                std::fs::write(path, changed).expect("modify in place");
            },
        );
        assert_eq!(result, Err(FileHashError::Changed));

        std::fs::write(&file, &data).expect("reset file");
        let replacement = root.join("replacement.bin");
        std::fs::write(&replacement, vec![b'c'; data.len()]).expect("write replacement");
        let result = hash_file_with_hook(
            &file.to_string_lossy(),
            Some(data.len() as u64),
            &cancel(),
            |path| {
                std::fs::rename(&replacement, path).expect("replace path");
            },
        );
        assert_eq!(result, Err(FileHashError::Changed));
        remove_all_best_effort(&root);
    }

    #[cfg(windows)]
    #[test]
    fn windows_cancellation_fails_closed_without_publishing() {
        let root = temp_dir("windows-cancel");
        let file = root.join("cancel.bin");
        std::fs::write(&file, b"data").expect("write fixture");
        let cancelling = Arc::new(AtomicBool::new(true));
        assert_eq!(
            hash_file(&file.to_string_lossy(), Some(4), &cancelling),
            Err(FileHashError::Changed)
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cancellation_fails_closed_without_publishing() {
        let root = temp_dir("cancel");
        let file = root.join("cancel.bin");
        std::fs::write(&file, b"data").expect("write fixture");
        let cancelling = Arc::new(AtomicBool::new(true));
        assert_eq!(
            hash_file(&file.to_string_lossy(), Some(4), &cancelling),
            Err(FileHashError::Changed)
        );
        remove_all_best_effort(&root);
    }

    #[cfg(windows)]
    const PROBE_SIZE: usize = 1_048_576;
    #[cfg(windows)]
    const PROBE_ALREADY_READ_OFFSET: usize = 1234;
    #[cfg(windows)]
    const PROBE_NOT_YET_READ_OFFSET: usize = HASH_BUFFER_BYTES + 1234;
    #[cfg(windows)]
    const PROBE_ORIGINAL_BYTE: u8 = b'a';
    #[cfg(windows)]
    const PROBE_ALREADY_READ_BYTE: u8 = b'b';
    #[cfg(windows)]
    const PROBE_NOT_YET_READ_BYTE: u8 = b'c';

    #[cfg(windows)]
    struct ProbeDir {
        path: PathBuf,
    }

    #[cfg(windows)]
    impl ProbeDir {
        fn new(tag: &str) -> Self {
            Self {
                path: temp_dir(tag),
            }
        }

        fn path(&self) -> &std::path::Path {
            &self.path
        }
    }

    #[cfg(windows)]
    impl Drop for ProbeDir {
        fn drop(&mut self) {
            remove_all_best_effort(&self.path);
        }
    }

    #[cfg(windows)]
    fn probe_sha256(bytes: &[u8]) -> String {
        use sha2::{Digest as _, Sha256};
        format!("{:x}", Sha256::digest(bytes))
    }

    #[cfg(windows)]
    fn probe_error_label(error: &FileHashError) -> &'static str {
        match error {
            FileHashError::InvalidPath => "InvalidPath",
            FileHashError::UnsupportedPlatform => "UnsupportedPlatform",
            FileHashError::NonLocal => "NonLocal",
            FileHashError::Symlink => "Symlink",
            FileHashError::Missing => "Missing",
            FileHashError::NotRegular => "NotRegular",
            FileHashError::Changed => "Changed",
            FileHashError::Io => "Io",
        }
    }

    #[cfg(windows)]
    fn probe_hash_result_label(result: &Result<FileDigests, FileHashError>) -> String {
        match result {
            Ok(_) => "Ok".to_string(),
            Err(error) => format!("Err({})", probe_error_label(error)),
        }
    }

    #[cfg(windows)]
    fn probe_open_result_label(
        result: &Result<super::windows::TestOpenedFile, FileHashError>,
    ) -> String {
        match result {
            Ok(_) => "Ok".to_string(),
            Err(error) => format!("Err({})", probe_error_label(error)),
        }
    }

    #[cfg(windows)]
    fn probe_io_result_label<T>(result: &std::io::Result<T>) -> String {
        match result {
            Ok(_) => "Ok".to_string(),
            Err(error) => format!(
                "Err(kind={:?},os={:?})",
                error.kind(),
                error.raw_os_error()
            ),
        }
    }

    #[cfg(windows)]
    fn probe_assert_after_first_read(progress: super::windows::ReadProgress) {
        assert_eq!(
            progress.read_count, 1,
            "read hook must run after exactly the first actual read"
        );
        assert_eq!(
            progress.chunk_len, HASH_BUFFER_BYTES,
            "first read must fill the production hash buffer"
        );
        assert_eq!(
            progress.total_read, progress.chunk_len as u64,
            "read hook must run after the first chunk before the next read"
        );
        assert_eq!(
            progress.total_read, HASH_BUFFER_BYTES as u64,
            "deterministic barrier must be the production 64 KiB read boundary"
        );
        assert!(
            progress.total_read < PROBE_SIZE as u64,
            "read hook must run before the final read reaches EOF"
        );
        assert!(
            PROBE_ALREADY_READ_OFFSET < HASH_BUFFER_BYTES,
            "already-read mutation offset must be in the consumed first chunk"
        );
        assert!(
            PROBE_NOT_YET_READ_OFFSET >= HASH_BUFFER_BYTES,
            "not-yet-read mutation offset must follow the consumed first chunk"
        );
        assert!(
            PROBE_NOT_YET_READ_OFFSET < PROBE_SIZE,
            "not-yet-read mutation offset must fit inside the fixture"
        );
        assert_ne!(
            PROBE_ALREADY_READ_OFFSET, PROBE_NOT_YET_READ_OFFSET,
            "two-byte mutation offsets must be distinct"
        );
        assert_ne!(
            PROBE_ALREADY_READ_BYTE, PROBE_NOT_YET_READ_BYTE,
            "two-byte mutation values must be distinct"
        );
    }

    #[cfg(windows)]
    fn probe_read_byte_at(path: &std::path::Path, offset: usize) -> u8 {
        use std::io::{Read, Seek, SeekFrom};

        assert!(
            offset < PROBE_SIZE,
            "probe byte offset must be inside the fixture"
        );
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .open(path)
            .expect("open mutation probe fixture for byte assertion");
        file.seek(SeekFrom::Start(offset as u64))
            .expect("seek mutation probe fixture for byte assertion");
        let mut byte = [0u8; 1];
        file.read_exact(&mut byte)
            .expect("read mutation probe fixture byte");
        byte[0]
    }

    #[cfg(windows)]
    fn probe_write_byte_in_place(path: &std::path::Path, offset: usize, value: u8) {
        use std::io::{Seek, SeekFrom, Write};

        assert!(
            offset < PROBE_SIZE,
            "probe mutation offset must be inside the fixture"
        );
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open mutation probe fixture for one-byte in-place write");
        file.seek(SeekFrom::Start(offset as u64))
            .expect("seek mutation probe fixture to mutation offset");
        file.write_all(&[value])
            .expect("write one-byte in-place mutation");
        file.flush()
            .expect("flush one-byte in-place mutation without truncating");
    }

    #[cfg(windows)]
    fn probe_mutation_case(case: &str, mutations: &[(usize, u8)]) {
        assert!(
            !mutations.is_empty(),
            "mutation case must contain at least one distinct byte mutation"
        );
        for (index, &(offset, value)) in mutations.iter().enumerate() {
            assert!(
                offset < PROBE_SIZE,
                "mutation offset must fit inside the fixture"
            );
            assert_ne!(
                value, PROBE_ORIGINAL_BYTE,
                "mutation must change the fixture byte"
            );
            for &(other_offset, _) in &mutations[..index] {
                assert_ne!(
                    offset, other_offset,
                    "mutation offsets must be distinct within a case"
                );
            }
        }
        match case {
            "already_read" => assert_eq!(
                mutations,
                [(PROBE_ALREADY_READ_OFFSET, PROBE_ALREADY_READ_BYTE)].as_slice()
            ),
            "not_yet_read" => assert_eq!(
                mutations,
                [(PROBE_NOT_YET_READ_OFFSET, PROBE_NOT_YET_READ_BYTE)].as_slice()
            ),
            "mixed" => {
                assert_eq!(
                    mutations,
                    [
                        (PROBE_ALREADY_READ_OFFSET, PROBE_ALREADY_READ_BYTE),
                        (PROBE_NOT_YET_READ_OFFSET, PROBE_NOT_YET_READ_BYTE),
                    ]
                    .as_slice(),
                    "mixed case must apply a distinct two-byte mutation, one already read and one not yet read"
                );
            }
            _ => panic!("unknown mutation case"),
        }

        let root = ProbeDir::new(&format!("windows-stream-{case}"));
        let file = root.path().join("live.bin");
        let data = vec![PROBE_ORIGINAL_BYTE; PROBE_SIZE];
        assert!(
            data.iter().all(|&byte| byte == PROBE_ORIGINAL_BYTE),
            "original fixture must be uniform before mutation"
        );
        std::fs::write(&file, &data).expect("write mutation probe fixture");
        assert_eq!(
            std::fs::read(&file).expect("read original mutation probe fixture"),
            data,
            "original fixture bytes must match the in-memory oracle bytes"
        );
        for &(offset, _) in mutations {
            assert_eq!(
                probe_read_byte_at(&file, offset),
                PROBE_ORIGINAL_BYTE,
                "fixture byte before mutation must be the original byte"
            );
        }

        let original_sha = probe_sha256(&data);
        let prefix_len = HASH_BUFFER_BYTES;
        let mut final_data = data.clone();
        let mut mixed_data = data.clone();
        for &(offset, value) in mutations {
            assert_eq!(final_data[offset], PROBE_ORIGINAL_BYTE);
            final_data[offset] = value;
            if offset >= prefix_len {
                mixed_data[offset] = value;
            }
        }
        assert_eq!(
            &mixed_data[..prefix_len],
            &data[..prefix_len],
            "mixed expected bytes must keep the old already-read prefix"
        );
        assert_eq!(
            &mixed_data[prefix_len..],
            &final_data[prefix_len..],
            "mixed expected bytes must use the new unread suffix"
        );
        let mixed_sha = probe_sha256(&mixed_data);
        let final_sha = probe_sha256(&final_data);
        if case == "mixed" {
            assert_ne!(
                mixed_data, data,
                "mixed expected bytes must differ from the original fixture"
            );
            assert_ne!(
                mixed_data, final_data,
                "mixed expected bytes must differ from the final fixture"
            );
            assert_ne!(
                mixed_sha, original_sha,
                "mixed expected SHA-256 must differ from original SHA-256"
            );
            assert_ne!(
                mixed_sha, final_sha,
                "mixed expected SHA-256 must differ from final SHA-256"
            );
            assert_ne!(
                original_sha, final_sha,
                "original and final fixture SHA-256 must be distinct"
            );
        }

        let mut hook_path_matched = false;
        let mut hook_progress = None;
        let result = super::windows::hash_with_read_hook_for_test(
            file.as_path(),
            Some(data.len() as u64),
            &cancel(),
            |observed_path, progress| {
                hook_path_matched = observed_path == file.as_path();
                hook_progress = Some(progress);
                probe_assert_after_first_read(progress);
                assert_eq!(
                    progress.total_read, prefix_len as u64,
                    "hook offset must be exactly the 64 KiB read boundary"
                );
                let already_count = mutations
                    .iter()
                    .filter(|&&(offset, _)| offset < progress.total_read as usize)
                    .count();
                let unread_count = mutations
                    .iter()
                    .filter(|&&(offset, _)| offset >= progress.total_read as usize)
                    .count();
                match case {
                    "already_read" => {
                        assert_eq!(already_count, 1);
                        assert_eq!(unread_count, 0);
                    }
                    "not_yet_read" => {
                        assert_eq!(already_count, 0);
                        assert_eq!(unread_count, 1);
                    }
                    "mixed" => {
                        assert_eq!(already_count, 1);
                        assert_eq!(unread_count, 1);
                    }
                    _ => panic!("unknown mutation case"),
                }
                assert_eq!(
                    std::fs::metadata(observed_path)
                        .expect("metadata before in-place mutation")
                        .len(),
                    PROBE_SIZE as u64,
                    "mutation hook must observe the original fixture length"
                );
                for &(offset, _) in mutations {
                    assert_eq!(
                        probe_read_byte_at(observed_path, offset),
                        PROBE_ORIGINAL_BYTE,
                        "hook must observe original fixture bytes before mutation"
                    );
                }
                for &(offset, value) in mutations {
                    probe_write_byte_in_place(observed_path, offset, value);
                    assert_eq!(
                        probe_read_byte_at(observed_path, offset),
                        value,
                        "hook must observe the one-byte in-place mutation at the expected offset"
                    );
                }
                assert_eq!(
                    std::fs::metadata(observed_path)
                        .expect("metadata after in-place mutation")
                        .len(),
                    PROBE_SIZE as u64,
                    "in-place one-byte writes must not truncate the fixture"
                );
            },
        );
        let progress = hook_progress.expect("read hook must fire after the first actual read");
        assert!(hook_path_matched, "read hook must observe the hashed path");
        probe_assert_after_first_read(progress);

        let final_bytes = std::fs::read(&file).expect("read final mutation probe fixture");
        assert_eq!(
            final_bytes.len(),
            PROBE_SIZE,
            "synthetic mutation must preserve file length"
        );
        assert_eq!(
            final_bytes, final_data,
            "in-place one-byte mutations must produce only the expected final fixture bytes"
        );
        for &(offset, value) in mutations {
            assert_eq!(
                final_bytes[offset], value,
                "fixture byte after mutation must match the expected final byte"
            );
        }
        assert_eq!(
            probe_sha256(&final_bytes),
            final_sha,
            "known final SHA-256 must match the fixture"
        );

        let result_label = probe_hash_result_label(&result);
        let returned_sha = result
            .as_ref()
            .ok()
            .map(|digests| digests.sha256.as_str())
            .unwrap_or("-");
        let relation = match &result {
            Ok(digests) => {
                let mut matched = Vec::new();
                if digests.sha256 == mixed_sha {
                    matched.push("mixed");
                }
                if digests.sha256 == original_sha {
                    matched.push("original");
                }
                if digests.sha256 == final_sha {
                    matched.push("final");
                }
                if matched.is_empty() {
                    "other".to_string()
                } else {
                    format!("equal_{}", matched.join("+equal_"))
                }
            }
            Err(_) => "not_ok".to_string(),
        };
        let err_changed = matches!(&result, Err(FileHashError::Changed));
        let result_size = result.as_ref().ok().map(|digests| digests.size);
        let mutation_offsets = mutations
            .iter()
            .map(|(offset, _)| offset.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let mutation_bytes = mutations
            .iter()
            .map(|(_, value)| value.to_string())
            .collect::<Vec<_>>()
            .join(",");
        eprintln!(
            "WINDOWS_HASH_STREAM_PROBE case={case} hook_read_count={} hook_chunk_len={} hook_total_read={} barrier=after_first_read fixture_size={} mutation_offsets={} mutation_bytes={} original_sha256={} mixed_sha256={} final_sha256={} returned={} returned_sha256={} digest_relation={} err_changed={} result_size={:?} same_length=true",
            progress.read_count,
            progress.chunk_len,
            progress.total_read,
            PROBE_SIZE,
            mutation_offsets,
            mutation_bytes,
            original_sha,
            mixed_sha,
            final_sha,
            result_label,
            returned_sha,
            relation,
            err_changed,
            result_size
        );
    }

    #[cfg(windows)]
    fn probe_unchanged_case() {
        let root = ProbeDir::new("windows-stream-unchanged");
        let file = root.path().join("live.bin");
        let data = vec![PROBE_ORIGINAL_BYTE; PROBE_SIZE];
        std::fs::write(&file, &data).expect("write unchanged probe fixture");
        assert_eq!(
            std::fs::read(&file).expect("read unchanged fixture bytes"),
            data,
            "unchanged control fixture bytes must match the oracle bytes"
        );
        let original_sha = probe_sha256(&data);

        let mut hook_progress = None;
        let result = super::windows::hash_with_read_hook_for_test(
            file.as_path(),
            Some(data.len() as u64),
            &cancel(),
            |observed_path, progress| {
                assert_eq!(observed_path, file.as_path());
                probe_assert_after_first_read(progress);
                hook_progress = Some(progress);
            },
        );
        let progress = hook_progress.expect("read hook must fire after the first actual read");
        probe_assert_after_first_read(progress);
        let final_bytes = std::fs::read(&file).expect("read unchanged final probe fixture");
        assert_eq!(final_bytes, data, "unchanged control fixture must not change");
        let final_sha = probe_sha256(&final_bytes);
        let digests = result.expect("unchanged control must hash successfully");
        assert_eq!(
            digests.sha256, original_sha,
            "unchanged control digest must match the original"
        );
        eprintln!(
            "WINDOWS_HASH_STREAM_PROBE case=unchanged hook_read_count={} hook_chunk_len={} hook_total_read={} barrier=after_first_read fixture_size={} mutation_offsets=- mutation_bytes=- original_sha256={} mixed_sha256={} final_sha256={} returned=Ok returned_sha256={} digest_relation={} err_changed=false result_size={:?} same_length=true",
            progress.read_count,
            progress.chunk_len,
            progress.total_read,
            PROBE_SIZE,
            original_sha,
            original_sha,
            final_sha,
            digests.sha256,
            if digests.sha256 == original_sha && final_sha == original_sha {
                "equal_original"
            } else {
                "other"
            },
            Some(digests.size)
        );
    }

    #[cfg(windows)]
    fn probe_path_replacement_case() {
        let root = ProbeDir::new("windows-stream-replacement");
        let file = root.path().join("live.bin");
        let replacement = root.path().join("replacement.bin");
        let data = vec![PROBE_ORIGINAL_BYTE; PROBE_SIZE];
        let replacement_data = vec![PROBE_NOT_YET_READ_BYTE; PROBE_SIZE];
        std::fs::write(&file, &data).expect("write replacement probe fixture");
        std::fs::write(&replacement, &replacement_data)
            .expect("write replacement probe control fixture");
        assert_eq!(
            std::fs::read(&file).expect("read replacement original fixture"),
            data,
            "replacement control original fixture bytes must match the oracle bytes"
        );
        assert_eq!(
            std::fs::read(&replacement).expect("read replacement control fixture"),
            replacement_data,
            "replacement control replacement fixture bytes must match the oracle bytes"
        );
        let original_sha = probe_sha256(&data);
        let replacement_sha = probe_sha256(&replacement_data);

        let mut hook_progress = None;
        let mut replacement_applied = false;
        let result = super::windows::hash_with_read_hook_for_test(
            file.as_path(),
            Some(data.len() as u64),
            &cancel(),
            |observed_path, progress| {
                assert_eq!(observed_path, file.as_path());
                probe_assert_after_first_read(progress);
                hook_progress = Some(progress);
                std::fs::rename(&replacement, observed_path)
                    .expect("replace path after first read in control hook");
                replacement_applied = true;
            },
        );
        let progress = hook_progress.expect("read hook must fire after the first actual read");
        probe_assert_after_first_read(progress);
        assert!(replacement_applied, "replacement control must replace the path");
        let final_bytes = std::fs::read(&file).expect("read replacement final probe fixture");
        assert_eq!(
            final_bytes, replacement_data,
            "replacement control must leave the replacement at the original path"
        );
        assert_eq!(
            probe_sha256(&final_bytes),
            replacement_sha,
            "replacement control final SHA-256 must match the replacement"
        );
        let result_label = probe_hash_result_label(&result);
        let returned_sha = result
            .as_ref()
            .ok()
            .map(|digests| digests.sha256.as_str())
            .unwrap_or("-");
        let relation = match &result {
            Ok(digests) if digests.sha256 == original_sha => "equal_original",
            Ok(digests) if digests.sha256 == replacement_sha => "equal_replacement",
            Ok(_) => "other",
            Err(_) => "not_ok",
        };
        let err_changed = matches!(&result, Err(FileHashError::Changed));
        eprintln!(
            "WINDOWS_HASH_STREAM_PROBE case=path_replacement hook_read_count={} hook_chunk_len={} hook_total_read={} barrier=after_first_read fixture_size={} mutation_offsets=- mutation_bytes=- original_sha256={} mixed_sha256=not_applicable final_sha256={} returned={} returned_sha256={} digest_relation={} err_changed={} replacement_applied=true same_length=true",
            progress.read_count,
            progress.chunk_len,
            progress.total_read,
            PROBE_SIZE,
            original_sha,
            replacement_sha,
            result_label,
            returned_sha,
            relation,
            err_changed
        );
        assert_eq!(
            result,
            Err(FileHashError::Changed),
            "path replacement control must fail closed"
        );
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "Windows streaming hash mutation diagnostic; run explicitly with --ignored"]
    fn windows_stream_mutation_probe() {
        eprintln!(
            "WINDOWS_HASH_STREAM_PROBE meta=start size={} buffer={} already_read_offset={} already_read_byte={} not_yet_read_offset={} not_yet_read_byte={} mixed_offsets=two_distinct barrier=after_first_read mutation_kind=in_place_one_byte_seek_write attempts_per_case=1",
            PROBE_SIZE,
            HASH_BUFFER_BYTES,
            PROBE_ALREADY_READ_OFFSET,
            PROBE_ALREADY_READ_BYTE,
            PROBE_NOT_YET_READ_OFFSET,
            PROBE_NOT_YET_READ_BYTE
        );
        probe_mutation_case(
            "already_read",
            &[(PROBE_ALREADY_READ_OFFSET, PROBE_ALREADY_READ_BYTE)],
        );
        probe_mutation_case(
            "not_yet_read",
            &[(PROBE_NOT_YET_READ_OFFSET, PROBE_NOT_YET_READ_BYTE)],
        );
        probe_mutation_case(
            "mixed",
            &[
                (PROBE_ALREADY_READ_OFFSET, PROBE_ALREADY_READ_BYTE),
                (PROBE_NOT_YET_READ_OFFSET, PROBE_NOT_YET_READ_BYTE),
            ],
        );
        probe_unchanged_case();
        probe_path_replacement_case();
        eprintln!(
            "WINDOWS_HASH_STREAM_PROBE_SUMMARY cases=already_read,not_yet_read,mixed,unchanged,path_replacement hook_after_first_read=true in_place_one_byte_writes=true mixed_oracle=true outcomes_only=true diagnostic_only=true"
        );
    }

    #[cfg(windows)]
    fn probe_rename_backup_case(case: &str, share: u32) {
        let root = ProbeDir::new(&format!("windows-rename-{case}"));
        let file = root.path().join("live.bin");
        let working = root.path().join("live.bin.surge");
        let backup = root.path().join("live.bin.surge-backup-0123456789abcdef");
        let original = vec![b'o'; 4096];
        let replacement = vec![b'w'; 4096];
        std::fs::write(&file, &original).expect("write rename probe destination fixture");
        std::fs::write(&working, &replacement).expect("write rename probe working fixture");

        let opened = super::windows::TestOpenedFile::open_with_share(&file, share);
        let open_label = probe_open_result_label(&opened);
        let mut backup_label = "skipped".to_string();
        let mut publish_label = "skipped".to_string();
        let mut content_match = "not_checked".to_string();
        let mut handle_read_label = "not_checked".to_string();
        let mut both_moves_succeeded = false;
        if let Ok(mut handle) = opened {
            let backup_result = std::fs::rename(&file, &backup);
            backup_label = probe_io_result_label(&backup_result);
            if backup_result.is_ok() {
                let publish_result = std::fs::rename(&working, &file);
                publish_label = probe_io_result_label(&publish_result);
                if publish_result.is_ok() {
                    both_moves_succeeded = true;
                    let backup_bytes = std::fs::read(&backup);
                    let destination_bytes = std::fs::read(&file);
                    content_match = match (backup_bytes, destination_bytes) {
                        (Ok(backup_bytes), Ok(destination_bytes)) => {
                            if backup_bytes == original && destination_bytes == replacement {
                                "true".to_string()
                            } else {
                                "false".to_string()
                            }
                        }
                        _ => "read_error".to_string(),
                    };
                }
            }
            let mut buffer = [0u8; 4];
            handle_read_label = probe_io_result_label(&handle.read_some(&mut buffer));
        }
        eprintln!(
            "WINDOWS_HASH_SHARE_PROBE case={case} open={open_label} backup_rename={backup_label} publish_rename={publish_label} backup_and_destination_match={content_match} open_handle_read={handle_read_label} rename_sequence=dest_to_backup_then_working_to_dest"
        );
        if both_moves_succeeded {
            assert_eq!(
                content_match, "true",
                "rename/backup sequence must preserve original and publish replacement"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "Windows write-denying sharing diagnostic; run explicitly with --ignored"]
    fn windows_write_denying_share_probe() {
        eprintln!(
            "WINDOWS_HASH_SHARE_PROBE meta=start candidate_share=READ|DELETE production_share=READ|WRITE|DELETE"
        );

        {
            let root = ProbeDir::new("windows-share-existing-writer");
            let file = root.path().join("live.bin");
            std::fs::write(&file, b"share probe fixture").expect("write share fixture");
            let existing_writer = std::fs::OpenOptions::new()
                .write(true)
                .open(&file)
                .expect("open existing writer");
            let candidate_open = super::windows::TestOpenedFile::open_with_share(
                &file,
                super::windows::WRITE_DENYING_FILE_SHARE,
            );
            let candidate_label = probe_open_result_label(&candidate_open);
            drop(candidate_open);
            let production_open = super::windows::TestOpenedFile::open_with_share(
                &file,
                super::windows::PRODUCTION_FILE_SHARE,
            );
            let production_label = probe_open_result_label(&production_open);
            assert!(
                production_open.is_ok(),
                "production sharing must still open alongside an existing writer"
            );
            drop(production_open);
            drop(existing_writer);
            let after_drop = super::windows::TestOpenedFile::open_with_share(
                &file,
                super::windows::WRITE_DENYING_FILE_SHARE,
            );
            let after_drop_label = probe_open_result_label(&after_drop);
            assert!(
                after_drop.is_ok(),
                "candidate sharing open must succeed after the existing writer closes"
            );
            eprintln!(
                "WINDOWS_HASH_SHARE_PROBE case=share_existing_writer existing_writer=open candidate_share_open={candidate_label} production_share_open={production_label} candidate_after_existing_writer_closed={after_drop_label}"
            );
        }

        {
            let root = ProbeDir::new("windows-share-new-writer");
            let file = root.path().join("live.bin");
            std::fs::write(&file, b"share probe fixture").expect("write share fixture");
            let mut candidate_handle = super::windows::TestOpenedFile::open_with_share(
                &file,
                super::windows::WRITE_DENYING_FILE_SHARE,
            )
            .expect("open candidate sharing handle");
            let mut buffer = [0u8; 4];
            let candidate_read_label =
                probe_io_result_label(&candidate_handle.read_some(&mut buffer));
            let candidate_writer = std::fs::OpenOptions::new().write(true).open(&file);
            let candidate_writer_label = probe_io_result_label(&candidate_writer);
            drop(candidate_writer);
            drop(candidate_handle);
            let writer_after_drop = std::fs::OpenOptions::new().write(true).open(&file);
            let writer_after_drop_label = probe_io_result_label(&writer_after_drop);
            assert!(
                writer_after_drop.is_ok(),
                "new writer must succeed after the candidate handle closes"
            );
            drop(writer_after_drop);
            let production_handle = super::windows::TestOpenedFile::open_with_share(
                &file,
                super::windows::PRODUCTION_FILE_SHARE,
            )
            .expect("open production sharing handle");
            let production_writer = std::fs::OpenOptions::new().write(true).open(&file);
            let production_writer_label = probe_io_result_label(&production_writer);
            assert!(
                production_writer.is_ok(),
                "production sharing must still allow a new writer"
            );
            drop(production_writer);
            drop(production_handle);
            eprintln!(
                "WINDOWS_HASH_SHARE_PROBE case=share_new_writer candidate_open=Ok candidate_read={candidate_read_label} candidate_share_new_writer={candidate_writer_label} writer_after_candidate_closed={writer_after_drop_label} production_share_new_writer={production_writer_label}"
            );
        }

        probe_rename_backup_case(
            "rename_backup_production",
            super::windows::PRODUCTION_FILE_SHARE,
        );
        probe_rename_backup_case(
            "rename_backup_candidate",
            super::windows::WRITE_DENYING_FILE_SHARE,
        );

        eprintln!(
            "WINDOWS_HASH_SHARE_PROBE_SUMMARY cases=share_existing_writer,share_new_writer,rename_backup_production,rename_backup_candidate production_sharing_unchanged=true actual_go_no_replace_primitive=deferred diagnostic_only=true"
        );
    }

    #[cfg(windows)]
    #[derive(Clone, Copy)]
    enum GoProbeShare {
        Stock,
        Candidate,
    }

    #[cfg(windows)]
    impl GoProbeShare {
        fn label(self) -> &'static str {
            match self {
                Self::Stock => "stock",
                Self::Candidate => "candidate",
            }
        }

        fn mask(self) -> u32 {
            match self {
                Self::Stock => super::windows::PRODUCTION_FILE_SHARE,
                Self::Candidate => super::windows::WRITE_DENYING_FILE_SHARE,
            }
        }
    }

    #[cfg(windows)]
    fn go_probe_original_bytes() -> Vec<u8> {
        let pattern = b"SURGUI_GO_RENAME_PROBE_ORIGINAL::";
        (0..4096)
            .map(|index| pattern[index % pattern.len()])
            .collect()
    }

    #[cfg(windows)]
    fn go_probe_replacement_bytes() -> Vec<u8> {
        let pattern = b"SURGUI_GO_RENAME_PROBE_REPLACEMENT::";
        (0..4096)
            .map(|index| pattern[index % pattern.len()])
            .collect()
    }

    #[cfg(windows)]
    fn go_probe_read_exact(path: &std::path::Path, expected: &[u8]) -> bool {
        std::fs::read(path)
            .map(|bytes| bytes == expected)
            .unwrap_or(false)
    }

    #[cfg(windows)]
    fn go_probe_target_state(
        path: &std::path::Path,
        original: &[u8],
        replacement: &[u8],
    ) -> &'static str {
        match std::fs::read(path) {
            Ok(bytes) if bytes == original => "original",
            Ok(bytes) if bytes == replacement => "replacement",
            Ok(_) => "other",
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => "missing",
            Err(_) => "unreadable",
        }
    }

    #[cfg(windows)]
    fn go_probe_working_state(
        path: &std::path::Path,
        replacement: &[u8],
    ) -> &'static str {
        match std::fs::metadata(path) {
            Ok(metadata) if metadata.is_file() => {
                if go_probe_read_exact(path, replacement) {
                    "present"
                } else {
                    "other"
                }
            }
            Ok(_) => "other",
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => "absent",
            Err(_) => "unreadable",
        }
    }

    #[cfg(windows)]
    fn go_probe_backup_state(
        directory: &std::path::Path,
        original: &[u8],
        replacement: &[u8],
    ) -> &'static str {
        let mut backup_count = 0usize;
        let mut backup_state = "other";
        if let Ok(entries) = std::fs::read_dir(directory) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if !name.contains(".surge-backup-") {
                    continue;
                }
                if !entry.file_type().map(|kind| kind.is_file()).unwrap_or(false) {
                    continue;
                }
                backup_count += 1;
                backup_state = match std::fs::read(entry.path()) {
                    Ok(bytes) if bytes == original => "original",
                    Ok(bytes) if bytes == replacement => "replacement",
                    _ => "other",
                };
            }
        }
        if backup_count == 0 {
            "absent"
        } else if backup_count == 1 {
            backup_state
        } else {
            "other"
        }
    }

    #[cfg(windows)]
    fn go_probe_hash_enum(result: &Result<FileDigests, FileHashError>) -> &'static str {
        match result {
            Ok(_) => "ok",
            Err(FileHashError::Changed) => "changed",
            Err(_) => "other_error",
        }
    }

    #[cfg(windows)]
    fn go_probe_hash_open_label(path: &std::path::Path, share: u32) -> &'static str {
        match super::windows::TestOpenedFile::open_with_share(path, share) {
            Ok(_) => "ok",
            Err(FileHashError::Io) => "err_io",
            Err(_) => "err_other",
        }
    }

    #[cfg(windows)]
    fn go_probe_writer_outcome(
        result: &std::io::Result<std::fs::File>,
    ) -> &'static str {
        match result {
            Ok(_) => "ok",
            Err(error) => match error.raw_os_error() {
                Some(32) => "sharing_violation",
                Some(5) => "access_denied",
                Some(33) => "lock_violation",
                _ => "other_error",
            },
        }
    }

    #[cfg(windows)]
    struct GoProbeMappedWriter {
        file: Option<std::fs::File>,
        mapping: HANDLE,
        view: *mut core::ffi::c_void,
    }

    #[cfg(windows)]
    impl GoProbeMappedWriter {
        fn new(path: &std::path::Path) -> Self {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .expect("open mapped writer fixture");
            let raw = file.as_raw_handle() as HANDLE;
            let mapping = unsafe {
                CreateFileMappingW(raw, std::ptr::null(), PAGE_READWRITE, 0, 0, std::ptr::null())
            };
            assert!(
                !mapping.is_null() && mapping != INVALID_HANDLE_VALUE,
                "create mapped writer view failed"
            );
            let view = unsafe { MapViewOfFile(mapping, FILE_MAP_WRITE, 0, 0, 0) }
                as *mut core::ffi::c_void;
            if view.is_null() {
                unsafe {
                    CloseHandle(mapping);
                }
                panic!("map writer view failed");
            }
            Self {
                file: Some(file),
                mapping,
                view,
            }
        }

        fn close_file_keep_mapping(&mut self) {
            let _ = self.file.take();
        }

        fn write_first_byte(&mut self, value: u8) -> bool {
            if self.view.is_null() {
                return false;
            }
            unsafe {
                *(self.view as *mut u8) = value;
                FlushViewOfFile(self.view as *const core::ffi::c_void, 1) != 0
            }
        }
    }

    #[cfg(windows)]
    impl Drop for GoProbeMappedWriter {
        fn drop(&mut self) {
            if !self.view.is_null() {
                unsafe {
                    UnmapViewOfFile(self.view as *const core::ffi::c_void);
                }
            }
            if !self.mapping.is_null() && self.mapping != INVALID_HANDLE_VALUE {
                unsafe {
                    CloseHandle(self.mapping);
                }
            }
            let _ = self.file.take();
        }
    }

    #[cfg(windows)]
    struct GoProbeChild {
        child: Option<std::process::Child>,
    }

    #[cfg(windows)]
    impl GoProbeChild {
        fn terminate(&mut self) {
            if let Some(mut child) = self.child.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    #[cfg(windows)]
    impl Drop for GoProbeChild {
        fn drop(&mut self) {
            self.terminate();
        }
    }

    #[cfg(windows)]
    fn run_go_probe_helper(
        directory: &std::path::Path,
        mode: &str,
        target: &std::path::Path,
        job: &str,
        marker: &str,
    ) -> &'static str {
        let helper = std::env::var_os("SURGUI_GO_RENAME_PROBE_HELPER")
            .map(PathBuf::from)
            .expect("Go rename probe helper is not configured");
        let result_path = directory.join("probe-result.txt");
        match std::fs::remove_file(&result_path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => panic!("Go rename probe result cleanup failed"),
        }
        let state_dir = directory.join("probe-state");
        let mut command = std::process::Command::new(helper);
        command
            .arg("-test.run=^TestSurguiWindowsGoRenameProbeHelper$")
            .arg("-test.timeout=8s")
            .arg("-test.count=1")
            .env_clear()
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .env("SURGUI_GO_RENAME_PROBE_MODE", mode)
            .env("SURGUI_GO_RENAME_PROBE_TARGET", target.as_os_str())
            .env("SURGUI_GO_RENAME_PROBE_RESULT", result_path.as_os_str())
            .env("SURGUI_GO_RENAME_PROBE_STATE", state_dir.as_os_str())
            .env("SURGUI_GO_RENAME_PROBE_JOB", job)
            .env("SURGUI_GO_RENAME_PROBE_MARKER", marker)
            .env("TEMP", directory.as_os_str())
            .env("TMP", directory.as_os_str())
            .env("TMPDIR", directory.as_os_str());
        for key in ["SystemRoot", "WINDIR", "SystemDrive"] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        let child = command.spawn().expect("spawn Go rename probe helper");
        let mut guard = GoProbeChild { child: Some(child) };
        let started = std::time::Instant::now();
        let status = loop {
            let wait_result = guard
                .child
                .as_mut()
                .expect("Go rename probe helper child missing")
                .try_wait();
            match wait_result {
                Ok(Some(status)) => {
                    let _ = guard.child.take();
                    break status;
                }
                Ok(None) => {
                    if started.elapsed() > std::time::Duration::from_secs(10) {
                        guard.terminate();
                        panic!("Go rename probe helper timed out");
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(_) => {
                    guard.terminate();
                    panic!("Go rename probe helper wait failed");
                }
            }
        };
        if !status.success() {
            return "helper_failed";
        }
        let metadata = match std::fs::metadata(&result_path) {
            Ok(metadata) => metadata,
            Err(_) => return "invalid",
        };
        if metadata.len() == 0 || metadata.len() > 64 {
            return "invalid";
        }
        let bytes = match std::fs::read(&result_path) {
            Ok(bytes) => bytes,
            Err(_) => return "invalid",
        };
        match bytes.as_slice() {
            b"ok" => "ok",
            b"failed" => "failed",
            b"candidate_exists" => "candidate_exists",
            b"manifest_exists" => "manifest_exists",
            b"recovery_required" => "recovery_required",
            b"unsupported" => "unsupported",
            b"target_changed" => "target_changed",
            b"invalid_mode" => "invalid_mode",
            _ => "invalid",
        }
    }

    #[cfg(windows)]
    fn go_probe_seed_pair(
        directory: &std::path::Path,
    ) -> (PathBuf, PathBuf, Vec<u8>, Vec<u8>) {
        let target = directory.join("live.bin");
        let working = directory.join("live.bin.surge");
        let original = go_probe_original_bytes();
        let replacement = go_probe_replacement_bytes();
        std::fs::write(&target, &original).expect("write Go rename probe target fixture");
        std::fs::write(&working, &replacement).expect("write Go rename probe working fixture");
        assert!(go_probe_read_exact(&target, &original));
        assert!(go_probe_read_exact(&working, &replacement));
        (target, working, original, replacement)
    }

    #[cfg(windows)]
    fn go_probe_existing_writer_handle(share: GoProbeShare) {
        let root = ProbeDir::new(&format!("go-writer-{}", share.label()));
        let file = root.path().join("live.bin");
        std::fs::write(&file, go_probe_original_bytes()).expect("write existing writer fixture");
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .open(&file)
            .expect("open existing writer");
        let open_during = go_probe_hash_open_label(&file, share.mask());
        drop(writer);
        let after_close = go_probe_hash_open_label(&file, share.mask());
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE case=existing_writer_handle share={} open_during={} after_close={}",
            share.label(),
            open_during,
            after_close
        );
        match share {
            GoProbeShare::Stock => assert_eq!(open_during, "ok"),
            GoProbeShare::Candidate => assert_eq!(open_during, "err_io"),
        }
        assert_eq!(after_close, "ok");
    }

    #[cfg(windows)]
    fn go_probe_existing_mapped_writer_handle_kept(share: GoProbeShare) {
        let root = ProbeDir::new(&format!("go-map-held-{}", share.label()));
        let file = root.path().join("live.bin");
        std::fs::write(&file, go_probe_original_bytes()).expect("write mapped writer fixture");
        let mapped = GoProbeMappedWriter::new(&file);
        let open_during = go_probe_hash_open_label(&file, share.mask());
        drop(mapped);
        let after_close = go_probe_hash_open_label(&file, share.mask());
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE case=existing_mapped_writer_handle_kept share={} mapped_view=ok open_during={} after_close={}",
            share.label(),
            open_during,
            after_close
        );
        match share {
            GoProbeShare::Stock => assert_eq!(open_during, "ok"),
            GoProbeShare::Candidate => assert_eq!(open_during, "err_io"),
        }
        assert_eq!(after_close, "ok");
    }

    #[cfg(windows)]
    fn go_probe_existing_mapped_writer_view_only(share: GoProbeShare) {
        let root = ProbeDir::new(&format!("go-map-view-{}", share.label()));
        let file = root.path().join("live.bin");
        let original = go_probe_original_bytes();
        std::fs::write(&file, &original).expect("write mapped view fixture");
        let mut mapped = GoProbeMappedWriter::new(&file);
        mapped.close_file_keep_mapping();
        let opened = super::windows::TestOpenedFile::open_with_share(&file, share.mask());
        let open_during = match &opened {
            Ok(_) => "ok",
            Err(FileHashError::Io) => "err_io",
            Err(_) => "err_other",
        };
        let write_ok = if opened.is_ok() {
            mapped.write_first_byte(0xA5)
        } else {
            false
        };
        drop(opened);
        drop(mapped);
        let mut expected = original;
        expected[0] = 0xA5;
        let bytes_exact = go_probe_read_exact(&file, &expected);
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE case=existing_mapped_writer_view_only share={} open_during={} mapped_write_while_held={} bytes_exact={}",
            share.label(),
            open_during,
            if write_ok { "ok" } else { "failed" },
            bytes_exact
        );
        assert_eq!(open_during, "ok");
        assert!(write_ok);
        assert!(bytes_exact);
    }

    #[cfg(windows)]
    fn go_probe_new_writer_while_held(share: GoProbeShare) {
        let root = ProbeDir::new(&format!("go-newwriter-{}", share.label()));
        let file = root.path().join("live.bin");
        std::fs::write(&file, go_probe_original_bytes()).expect("write new writer fixture");
        let handle = super::windows::TestOpenedFile::open_with_share(&file, share.mask())
            .expect("open new writer hash handle");
        let writer = std::fs::OpenOptions::new().write(true).open(&file);
        let writer_during = go_probe_writer_outcome(&writer);
        drop(writer);
        let mapped_writer_during = if writer_during == "ok" {
            let _mapped = GoProbeMappedWriter::new(&file);
            "ok"
        } else {
            "blocked_at_open"
        };
        drop(handle);
        let mut after = std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&file)
            .expect("open writer after hash handle close");
        let exact_bytes = b"new writer after close synthetic bytes";
        after
            .write_all(exact_bytes)
            .expect("write after hash handle close");
        after.flush().expect("flush after hash handle close");
        drop(after);
        let bytes_exact = go_probe_read_exact(&file, exact_bytes);
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE case=new_writer_while_held share={} writer_during={} mapped_writer_during={} writer_after_close=ok bytes_exact={}",
            share.label(),
            writer_during,
            mapped_writer_during,
            bytes_exact
        );
        match share {
            GoProbeShare::Stock => {
                assert_eq!(writer_during, "ok");
                assert_eq!(mapped_writer_during, "ok");
            }
            GoProbeShare::Candidate => {
                assert_eq!(writer_during, "sharing_violation");
                assert_eq!(mapped_writer_during, "blocked_at_open");
            }
        }
        assert!(bytes_exact);
    }

    #[cfg(windows)]
    fn go_probe_replace_during_hold(share: GoProbeShare) {
        let root = ProbeDir::new(&format!("go-replace-held-{}", share.label()));
        let (target, working, original, replacement) = go_probe_seed_pair(root.path());
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let mut helper_outcome = "not_run";
        let result = super::windows::hash_with_read_hook_and_share_for_test(
            target.as_path(),
            Some(original.len() as u64),
            &cancel_flag,
            share.mask(),
            |observed_path, progress| {
                assert_eq!(progress.read_count, 1);
                assert!(observed_path == target.as_path());
                helper_outcome = run_go_probe_helper(
                    root.path(),
                    "replacement",
                    observed_path,
                    "go-probe-job-1",
                    "go-probe-marker-1",
                );
            },
        );
        let hash_outcome = go_probe_hash_enum(&result);
        let target_state = go_probe_target_state(&target, &original, &replacement);
        let working_state = go_probe_working_state(&working, &replacement);
        let backup_state = go_probe_backup_state(root.path(), &original, &replacement);
        let first_published_exact = target_state == "replacement"
            && working_state == "absent"
            && backup_state == "original"
            && go_probe_read_exact(&target, &replacement);
        let first_preserved_exact = target_state == "original"
            && working_state == "present"
            && backup_state == "absent"
            && go_probe_read_exact(&target, &original)
            && go_probe_read_exact(&working, &replacement);
        let bytes_exact = if helper_outcome == "ok" {
            first_published_exact
        } else {
            first_preserved_exact
        };
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE case=replacement_during_hold share={} helper_outcome={} hash_outcome={} target_state={} working_state={} backup_state={} bytes_exact={}",
            share.label(),
            helper_outcome,
            hash_outcome,
            target_state,
            working_state,
            backup_state,
            bytes_exact
        );

        let fresh_root: Option<ProbeDir>;
        let (post_target, post_working, post_original, post_replacement);
        if helper_outcome == "ok" {
            let fresh = ProbeDir::new(&format!("go-replace-post-{}", share.label()));
            let (fresh_target, fresh_working, fresh_original, fresh_replacement) =
                go_probe_seed_pair(fresh.path());
            fresh_root = Some(fresh);
            post_target = fresh_target;
            post_working = fresh_working;
            post_original = fresh_original;
            post_replacement = fresh_replacement;
        } else {
            fresh_root = None;
            post_target = target;
            post_working = working;
            post_original = original;
            post_replacement = replacement;
        }
        let post_directory = fresh_root
            .as_ref()
            .map(|root| root.path())
            .unwrap_or_else(|| root.path());
        let post_outcome = run_go_probe_helper(
            post_directory,
            "replacement",
            &post_target,
            "go-probe-job-2",
            "go-probe-marker-2",
        );
        let post_target_state =
            go_probe_target_state(&post_target, &post_original, &post_replacement);
        let post_working_state = go_probe_working_state(&post_working, &post_replacement);
        let post_backup_state =
            go_probe_backup_state(post_directory, &post_original, &post_replacement);
        let post_bytes_exact = post_target_state == "replacement"
            && post_working_state == "absent"
            && post_backup_state == "original";
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE case=replacement_post_close share={} helper_outcome={} target_state={} working_state={} backup_state={} bytes_exact={}",
            share.label(),
            post_outcome,
            post_target_state,
            post_working_state,
            post_backup_state,
            post_bytes_exact
        );
        assert_eq!(post_outcome, "ok");
        assert_eq!(post_target_state, "replacement");
        assert_eq!(post_working_state, "absent");
        assert_eq!(post_backup_state, "original");
        assert!(post_bytes_exact);
        if helper_outcome == "ok" {
            assert_eq!(hash_outcome, "changed");
            assert_eq!(target_state, "replacement");
            assert_eq!(working_state, "absent");
            assert_eq!(backup_state, "original");
        } else {
            assert_eq!(helper_outcome, "failed");
            assert_eq!(hash_outcome, "ok");
            assert_eq!(target_state, "original");
            assert_eq!(working_state, "present");
            assert_eq!(backup_state, "absent");
        }
        assert!(bytes_exact);
        drop(fresh_root);
    }

    #[cfg(windows)]
    fn go_probe_normal_finalize_during_hold(share: GoProbeShare) {
        let root = ProbeDir::new(&format!("go-normal-held-{}", share.label()));
        let (target, working, original, replacement) = go_probe_seed_pair(root.path());
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let mut helper_outcome = "not_run";
        let result = super::windows::hash_with_read_hook_and_share_for_test(
            target.as_path(),
            Some(original.len() as u64),
            &cancel_flag,
            share.mask(),
            |observed_path, progress| {
                assert_eq!(progress.read_count, 1);
                assert!(observed_path == target.as_path());
                helper_outcome =
                    run_go_probe_helper(root.path(), "normal", observed_path, "", "");
            },
        );
        let hash_outcome = go_probe_hash_enum(&result);
        let target_state = go_probe_target_state(&target, &original, &replacement);
        let working_state = go_probe_working_state(&working, &replacement);
        let state = if target_state == "replacement" && working_state == "absent" {
            "published"
        } else if target_state == "original" && working_state == "present" {
            "unchanged"
        } else {
            "other"
        };
        let bytes_exact = if state == "published" {
            go_probe_read_exact(&target, &replacement)
        } else if state == "unchanged" {
            go_probe_read_exact(&target, &original)
                && go_probe_read_exact(&working, &replacement)
        } else {
            false
        };
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE case=normal_finalize_during_hold share={} helper_outcome={} hash_outcome={} state={} working_state={} bytes_exact={}",
            share.label(),
            helper_outcome,
            hash_outcome,
            state,
            working_state,
            bytes_exact
        );
        let fresh_root: Option<ProbeDir>;
        let (post_target, post_working, post_original, post_replacement);
        if state == "unchanged" {
            fresh_root = None;
            post_target = target;
            post_working = working;
            post_original = original;
            post_replacement = replacement;
        } else {
            let fresh = ProbeDir::new(&format!("go-normal-post-{}", share.label()));
            let (fresh_target, fresh_working, fresh_original, fresh_replacement) =
                go_probe_seed_pair(fresh.path());
            fresh_root = Some(fresh);
            post_target = fresh_target;
            post_working = fresh_working;
            post_original = fresh_original;
            post_replacement = fresh_replacement;
        }
        let post_directory = fresh_root
            .as_ref()
            .map(|root| root.path())
            .unwrap_or_else(|| root.path());
        let post_outcome =
            run_go_probe_helper(post_directory, "normal", &post_target, "", "");
        let post_target_state =
            go_probe_target_state(&post_target, &post_original, &post_replacement);
        let post_working_state = go_probe_working_state(&post_working, &post_replacement);
        let post_bytes_exact =
            post_target_state == "replacement" && post_working_state == "absent";
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE case=normal_finalize_post_close share={} helper_outcome={} state={} working_state={} bytes_exact={}",
            share.label(),
            post_outcome,
            if post_target_state == "replacement" {
                "published"
            } else {
                "other"
            },
            post_working_state,
            post_bytes_exact
        );
        assert_eq!(post_outcome, "ok");
        assert_eq!(post_target_state, "replacement");
        assert_eq!(post_working_state, "absent");
        assert!(post_bytes_exact);
        assert_eq!(helper_outcome, "ok");
        assert!(bytes_exact);
        match state {
            "published" => assert_eq!(hash_outcome, "changed"),
            "unchanged" => assert_eq!(hash_outcome, "ok"),
            _ => panic!("unexpected normal finalize state"),
        }
        drop(fresh_root);
    }

    #[cfg(windows)]
    fn go_probe_cancel_releases_handle(share: GoProbeShare) {
        let root = ProbeDir::new(&format!("go-cancel-{}", share.label()));
        let (target, working, original, replacement) = go_probe_seed_pair(root.path());
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let cancel_setter = Arc::clone(&cancel_flag);
        let mut hook_fired = false;
        let result = super::windows::hash_with_read_hook_and_share_for_test(
            target.as_path(),
            Some(original.len() as u64),
            &cancel_flag,
            share.mask(),
            |observed_path, progress| {
                assert_eq!(progress.read_count, 1);
                assert!(observed_path == target.as_path());
                hook_fired = true;
                cancel_setter.store(true, Ordering::SeqCst);
            },
        );
        let hash_outcome = go_probe_hash_enum(&result);
        assert!(hook_fired);
        let writer_after_cancel = {
            let writer = std::fs::OpenOptions::new().write(true).open(&target);
            go_probe_writer_outcome(&writer)
        };
        let helper_outcome = run_go_probe_helper(
            root.path(),
            "replacement",
            &target,
            "go-cancel-job",
            "go-cancel-marker",
        );
        let target_state = go_probe_target_state(&target, &original, &replacement);
        let working_state = go_probe_working_state(&working, &replacement);
        let backup_state = go_probe_backup_state(root.path(), &original, &replacement);
        let bytes_exact = target_state == "replacement"
            && working_state == "absent"
            && backup_state == "original";
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE case=cancel_releases_handle share={} hash_outcome={} writer_after_cancel={} helper_outcome={} target_state={} working_state={} backup_state={} bytes_exact={}",
            share.label(),
            hash_outcome,
            writer_after_cancel,
            helper_outcome,
            target_state,
            working_state,
            backup_state,
            bytes_exact
        );
        assert_eq!(hash_outcome, "changed");
        assert_eq!(writer_after_cancel, "ok");
        assert_eq!(helper_outcome, "ok");
        assert_eq!(target_state, "replacement");
        assert_eq!(working_state, "absent");
        assert_eq!(backup_state, "original");
        assert!(bytes_exact);
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "Windows cross-process Go rename diagnostic; run explicitly with --ignored"]
    fn windows_go_rename_cross_process_probe() {
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE meta=start cross_process=true shares=stock,candidate helper=patched_surge_same_package helper_functions=finalizeCompletedFile,retryRename,osRename,finalizeArtifactReplaceWithRecovery,renameArtifactNoReplace full_lifecycle=false surge_compatibility_claim=false diagnostic_only=true"
        );
        for share in [GoProbeShare::Stock, GoProbeShare::Candidate] {
            go_probe_existing_writer_handle(share);
            go_probe_existing_mapped_writer_handle_kept(share);
            go_probe_existing_mapped_writer_view_only(share);
            go_probe_new_writer_while_held(share);
            go_probe_replace_during_hold(share);
            go_probe_normal_finalize_during_hold(share);
            go_probe_cancel_releases_handle(share);
        }
        eprintln!(
            "WINDOWS_HASH_GO_RENAME_PROBE_SUMMARY cases=18 helper_invocations=10 diagnostic_only=true full_lifecycle=false surge_compatibility_claim=false"
        );
    }
}
