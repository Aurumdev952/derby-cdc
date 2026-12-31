//! The few file operations that differ between Unix and Windows.
use std::fs::File;
use std::io::{Error, ErrorKind, Result};
use std::path::Path;

pub trait FileAt {
    fn read_at(&self, b: &mut [u8], at: u64) -> Result<usize>;
    fn write_at(&self, b: &[u8], at: u64) -> Result<usize>;
    fn read_exact_at(&self, mut b: &mut [u8], mut at: u64) -> Result<()> {
        while !b.is_empty() {
            match self.read_at(b, at) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(n) => {
                    b = &mut b[n..];
                    at += n as u64;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
    fn write_all_at(&self, mut b: &[u8], mut at: u64) -> Result<()> {
        while !b.is_empty() {
            match self.write_at(b, at) {
                Ok(0) => return Err(ErrorKind::WriteZero.into()),
                Ok(n) => {
                    b = &b[n..];
                    at += n as u64;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

#[cfg(unix)]
impl FileAt for File {
    fn read_at(&self, b: &mut [u8], at: u64) -> Result<usize> {
        std::os::unix::fs::FileExt::read_at(self, b, at)
    }
    fn write_at(&self, b: &[u8], at: u64) -> Result<usize> {
        std::os::unix::fs::FileExt::write_at(self, b, at)
    }
}
#[cfg(windows)]
impl FileAt for File {
    fn read_at(&self, b: &mut [u8], at: u64) -> Result<usize> {
        std::os::windows::fs::FileExt::seek_read(self, b, at)
    }
    fn write_at(&self, b: &[u8], at: u64) -> Result<usize> {
        std::os::windows::fs::FileExt::seek_write(self, b, at)
    }
}

/// Identifies a file whatever name it was opened by, so a replaced file can be told from the original.
#[cfg(unix)]
pub fn file_id(f: &File) -> Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = f.metadata()?;
    Ok((m.dev(), m.ino()))
}
#[cfg(windows)]
pub fn file_id(f: &File) -> Result<(u64, u64)> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION};
    let mut i: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(f.as_raw_handle() as _, &mut i) } == 0 {
        return Err(Error::last_os_error());
    }
    Ok((i.dwVolumeSerialNumber as u64, (i.nFileIndexHigh as u64) << 32 | i.nFileIndexLow as u64))
}
pub fn path_id(p: &Path) -> Result<(u64, u64)> {
    file_id(&File::open(p)?)
}

/// Make a new directory entry durable. Windows has no such call; NTFS journals its directories.
pub fn sync_dir(d: &Path) -> Result<()> {
    if cfg!(unix) { File::open(d)?.sync_all() } else { Ok(()) }
}

/// Bytes this process may still write to the disk that holds `p`.
#[cfg(unix)]
pub fn free_space(p: &Path) -> Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(p.as_os_str().as_bytes())?;
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut s) } != 0 {
        return Err(Error::last_os_error());
    }
    #[allow(clippy::unnecessary_cast)] // their width differs between systems
    Ok(s.f_bavail as u64 * s.f_frsize as u64)
}
#[cfg(windows)]
pub fn free_space(p: &Path) -> Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
    let w: Vec<u16> = p.as_os_str().encode_wide().chain([0]).collect();
    let mut free = 0u64;
    if unsafe { GetDiskFreeSpaceExW(w.as_ptr(), &mut free, std::ptr::null_mut(), std::ptr::null_mut()) } == 0 {
        return Err(Error::last_os_error());
    }
    Ok(free)
}

/// Replace `to`. On Windows a virus scanner can hold a file for a moment, which makes the rename fail.
pub fn replace(from: &Path, to: &Path) -> Result<()> {
    let mut tries = 0;
    loop {
        match std::fs::rename(from, to) {
            Err(e) if cfg!(windows) && e.kind() == ErrorKind::PermissionDenied && tries < 20 => {
                tries += 1;
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            r => return r.map_err(|e| Error::new(e.kind(), format!("replacing {}: {e}", to.display()))),
        }
    }
}
