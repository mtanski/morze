//! Guardrails and advisory locking for extent store target paths.
//!
//! Ensures mutating tools (`snode --device`, `snode-fsck format*`,
//! `snode-fsck populate-extent`) refuse unsafe raw block devices and
//! prevent concurrent writers from opening the same extent store.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileTypeExt;
use std::path::Path;

/// The only raw block device allowed for automated or local formatting/writes.
const ALLOWED_BLOCK_DEVICE: &str = "/dev/nvme0n1p4";

/// RAII handle holding an exclusive non-blocking `flock(2)` on an extent device.
///
/// The lock is released automatically when this value is dropped.
pub struct DeviceLock(File);

impl DeviceLock {
    /// Return a reference to the locked file descriptor.
    pub fn file(&self) -> &File {
        &self.0
    }
}

/// Pure policy check verifying that a canonicalized block device path is
/// allow-listed and not currently listed as mounted in `mounts` (in
/// `/proc/mounts` format).
pub fn check_block_device_allowed(canonical: &Path, mounts: &str) -> io::Result<()> {
    let allowed = Path::new(ALLOWED_BLOCK_DEVICE);
    if canonical != allowed {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to write block device {}: only {} is allowed",
                canonical.display(),
                ALLOWED_BLOCK_DEVICE
            ),
        ));
    }
    for line in mounts.lines() {
        let Some(dev) = line.split_whitespace().next() else {
            continue;
        };
        if dev == ALLOWED_BLOCK_DEVICE {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("refusing to write mounted block device {ALLOWED_BLOCK_DEVICE}"),
            ));
        }
    }
    Ok(())
}

/// Validate a target path before formatting or opening it for write access.
///
/// Regular files and not-yet-existing paths are allowed. Block devices must
/// canonicalize to `/dev/nvme0n1p4` and must not appear as the mounted device
/// in column 0 of `/proc/mounts`.
pub fn validate_target_before_format(path: &Path) -> io::Result<()> {
    let meta = match fs::metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    if !meta.file_type().is_block_device() {
        return Ok(());
    }
    let canonical = fs::canonicalize(path)?;
    let mounts = fs::read_to_string("/proc/mounts")?;
    check_block_device_allowed(&canonical, &mounts)
}

/// Validate (when `write_access` is true) and acquire an exclusive non-blocking
/// `flock(2)` on an extent store file or block device.
///
/// Returns `ErrorKind::WouldBlock` if another process already holds the lock.
pub fn lock_and_validate_extent_device(path: &Path, write_access: bool) -> io::Result<DeviceLock> {
    if write_access {
        validate_target_before_format(path)?;
    }
    let file = OpenOptions::new().read(true).write(write_access).open(path)?;
    match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(DeviceLock(file)),
        Err(rustix::io::Errno::WOULDBLOCK) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!(
                "extent device {} is already locked by another process",
                path.display()
            ),
        )),
        Err(e) => Err(io::Error::from_raw_os_error(e.raw_os_error())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn unique_temp_file(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "morze-device-guard-{tag}-{}-{nanos}.img",
            std::process::id()
        ))
    }

    #[test]
    fn check_block_device_allowed_rejects_other_devices() {
        let err = check_block_device_allowed(Path::new("/dev/nvme0n1p1"), "").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        let err = check_block_device_allowed(Path::new("/dev/sda"), "").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn check_block_device_allowed_rejects_mounted_nvme0n1p4() {
        let mounts = "/dev/nvme0n1p2 / ext4 rw,relatime 0 0\n\
                      /dev/nvme0n1p4 /mnt/data ext4 rw,relatime 0 0\n";
        let err = check_block_device_allowed(Path::new("/dev/nvme0n1p4"), mounts).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn check_block_device_allowed_accepts_unmounted_nvme0n1p4() {
        let mounts = "/dev/nvme0n1p2 / ext4 rw,relatime 0 0\n\
                      /dev/nvme0n1p40 /mnt/other ext4 rw,relatime 0 0\n\
                      tmpfs /mnt/nvme0n1p4 tmpfs rw 0 0\n";
        assert!(check_block_device_allowed(Path::new("/dev/nvme0n1p4"), mounts).is_ok());
    }

    #[test]
    fn double_lock_returns_would_block_and_drop_releases() {
        let path = unique_temp_file("flock");
        File::create(&path).unwrap();

        let lock1 = lock_and_validate_extent_device(&path, true).unwrap();
        let err = match lock_and_validate_extent_device(&path, true) {
            Err(e) => e,
            Ok(_) => panic!("second lock while first is held must fail"),
        };
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        drop(lock1);
        let lock2 = lock_and_validate_extent_device(&path, true).unwrap();
        assert!(lock2.file().metadata().is_ok());
        drop(lock2);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn validate_target_allows_regular_and_missing_paths() {
        let missing = unique_temp_file("missing");
        assert!(validate_target_before_format(&missing).is_ok());

        let regular = unique_temp_file("regular");
        File::create(&regular).unwrap();
        assert!(validate_target_before_format(&regular).is_ok());
        let _ = fs::remove_file(&regular);
    }
}
