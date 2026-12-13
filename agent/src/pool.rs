//! Cluster resource pool held by a node agent.
//!
//! The agent lends real resources to the control plane on request:
//!
//! - **RAM**: anonymous `mmap` regions that are faulted in immediately, so the
//!   pages exist and are backed by the node's physical memory before the
//!   allocation is acknowledged. The control plane can then read and write
//!   arbitrary ranges of another machine's RAM over gRPC.
//! - **VRAM**: real device allocations through the CUDA driver (`vram.rs`),
//!   readable and writable the same way.
//!
//! The agent, not the control plane, enforces the limits: an allocation that
//! would exceed this node's advertised share is refused with an error instead
//! of over-committing the machine.

use crate::vram;
use std::collections::HashMap;
use std::sync::Mutex;

/// What kind of memory an allocation holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Ram,
    Vram,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Ram => "ram",
            Kind::Vram => "vram",
        }
    }
}

struct Allocation {
    kind: Kind,
    size: u64,
    /// GPU device index for `Kind::Vram`, -1 for RAM.
    device: i32,
    /// Base address of the `mmap` region for RAM allocations.
    ram_ptr: usize,
    /// CUDA device pointer for VRAM allocations.
    vram_ptr: u64,
}

pub struct ResourcePool {
    allocations: Mutex<HashMap<String, Allocation>>,
    max_ram_bytes: u64,
    max_vram_bytes: u64,
}

impl ResourcePool {
    /// `max_ram_bytes` / `max_vram_bytes` of 0 mean "no explicit cap": RAM is
    /// then bounded by what the OS reports as available at request time, and
    /// VRAM by what the driver reports as free.
    pub fn new(max_ram_bytes: u64, max_vram_bytes: u64) -> Self {
        Self {
            allocations: Mutex::new(HashMap::new()),
            max_ram_bytes,
            max_vram_bytes,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Allocation>> {
        self.allocations.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Bytes of this node's resources currently lent out: RAM and VRAM.
    #[allow(dead_code)] // used for logging in node_service.rs
    pub fn reserved(&self) -> (u64, u64) {
        let map = self.lock();
        let ram = map
            .values()
            .filter(|a| a.kind == Kind::Ram)
            .map(|a| a.size)
            .sum();
        let vram = map
            .values()
            .filter(|a| a.kind == Kind::Vram)
            .map(|a| a.size)
            .sum();
        (ram, vram)
    }

    /// Reserve real, page-backed RAM on this node.
    pub fn allocate_ram(&self, id: &str, size: u64) -> Result<u64, String> {
        if size == 0 {
            return Err("size_bytes must be > 0".to_string());
        }
        let mut map = self.lock();
        if map.contains_key(id) {
            return Err(format!("allocation {id} already exists on this node"));
        }

        let reserved: u64 = map
            .values()
            .filter(|a| a.kind == Kind::Ram)
            .map(|a| a.size)
            .sum();

        let limit = if self.max_ram_bytes > 0 {
            self.max_ram_bytes
        } else {
            available_ram_bytes()
        };
        if reserved.saturating_add(size) > limit {
            return Err(format!(
                "not enough poolable RAM on this node: {reserved} bytes already lent, \
                 {size} requested, limit {limit} bytes"
            ));
        }

        // MAP_NORESERVE avoids reserving swap up front; the explicit write
        // below faults in and commits the pages, which is what makes the
        // allocation real rather than a promise.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size as usize,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(format!(
                "mmap of {size} bytes failed: {}",
                std::io::Error::last_os_error()
            ));
        }

        // Ask for transparent hugepages; best effort only.
        unsafe {
            libc::madvise(ptr, size as usize, libc::MADV_HUGEPAGE);
            std::ptr::write_bytes(ptr as *mut u8, 0, size as usize);
        }

        map.insert(
            id.to_string(),
            Allocation {
                kind: Kind::Ram,
                size,
                device: -1,
                ram_ptr: ptr as usize,
                vram_ptr: 0,
            },
        );
        tracing::info!(
            allocation_id = id,
            size_bytes = size,
            "RAM pooled to control plane"
        );
        Ok(size)
    }

    /// Reserve real VRAM on this node's GPU.
    ///
    /// `gpu_index` of -1 picks the first device with enough free memory.
    pub fn allocate_vram(&self, id: &str, size: u64, gpu_index: i32) -> Result<(i32, u64), String> {
        if size == 0 {
            return Err("size_bytes must be > 0".to_string());
        }
        let mut map = self.lock();
        if map.contains_key(id) {
            return Err(format!("allocation {id} already exists on this node"));
        }

        let candidates: Vec<i32> = if gpu_index >= 0 {
            vec![gpu_index]
        } else {
            let count = vram::device_count()?;
            (0..count).collect()
        };
        if candidates.is_empty() {
            return Err("this node has no CUDA devices".to_string());
        }

        let mut last_error = String::from("no GPU had enough free VRAM");
        for device in candidates {
            let (free, total) = match vram::memory_info(device) {
                Ok(info) => info,
                Err(e) => {
                    last_error = e;
                    continue;
                }
            };
            let reserved: u64 = map
                .values()
                .filter(|a| a.kind == Kind::Vram && a.device == device)
                .map(|a| a.size)
                .sum();
            let usable = if self.max_vram_bytes > 0 {
                self.max_vram_bytes.min(total)
            } else {
                total
            };
            if reserved.saturating_add(size) > usable || size > free {
                last_error = format!(
                    "GPU {device} has {free} bytes free and {reserved} already lent; \
                     cannot lend {size} bytes"
                );
                continue;
            }
            let ptr = vram::allocate(device, size)?;
            map.insert(
                id.to_string(),
                Allocation {
                    kind: Kind::Vram,
                    size,
                    device,
                    ram_ptr: 0,
                    vram_ptr: ptr,
                },
            );
            tracing::info!(
                allocation_id = id,
                size_bytes = size,
                gpu = device,
                "VRAM pooled to control plane"
            );
            return Ok((device, ptr));
        }
        Err(last_error)
    }

    /// Copy bytes into a RAM or VRAM allocation.
    pub fn write(&self, id: &str, offset: u64, data: &[u8]) -> Result<u64, String> {
        let map = self.lock();
        let alloc = map
            .get(id)
            .ok_or_else(|| format!("allocation {id} is not held by this node"))?;
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| "offset overflow".to_string())?;
        if end > alloc.size {
            return Err(format!(
                "write of {} bytes at offset {offset} exceeds allocation size {}",
                data.len(),
                alloc.size
            ));
        }
        match alloc.kind {
            Kind::Ram => {
                let dst = (alloc.ram_ptr as *mut u8).wrapping_add(offset as usize);
                unsafe { std::ptr::copy_nonoverlapping(data.as_ptr(), dst, data.len()) };
            }
            Kind::Vram => vram::write(alloc.device, alloc.vram_ptr, offset, data)?,
        }
        Ok(data.len() as u64)
    }

    /// Copy bytes out of a RAM or VRAM allocation.
    pub fn read(&self, id: &str, offset: u64, len: u64) -> Result<Vec<u8>, String> {
        let map = self.lock();
        let alloc = map
            .get(id)
            .ok_or_else(|| format!("allocation {id} is not held by this node"))?;
        let end = offset
            .checked_add(len)
            .ok_or_else(|| "offset overflow".to_string())?;
        if end > alloc.size {
            return Err(format!(
                "read of {len} bytes at offset {offset} exceeds allocation size {}",
                alloc.size
            ));
        }
        match alloc.kind {
            Kind::Ram => {
                let src = (alloc.ram_ptr as *const u8).wrapping_add(offset as usize);
                let mut out = vec![0u8; len as usize];
                unsafe { std::ptr::copy_nonoverlapping(src, out.as_mut_ptr(), len as usize) };
                Ok(out)
            }
            Kind::Vram => vram::read(alloc.device, alloc.vram_ptr, offset, len as usize),
        }
    }

    /// Release an allocation. Returns false when the ID is unknown.
    pub fn free(&self, id: &str) -> bool {
        let alloc = {
            let mut map = self.lock();
            match map.remove(id) {
                Some(alloc) => alloc,
                None => return false,
            }
        };
        match alloc.kind {
            Kind::Ram => unsafe {
                libc::munmap(alloc.ram_ptr as *mut libc::c_void, alloc.size as usize);
            },
            Kind::Vram => {
                if let Err(e) = vram::free(alloc.device, alloc.vram_ptr) {
                    tracing::error!(allocation_id = id, error = %e, "failed to free VRAM");
                    return false;
                }
            }
        }
        tracing::info!(
            allocation_id = id,
            kind = alloc.kind.as_str(),
            "pooled memory released"
        );
        true
    }
}

impl Drop for ResourcePool {
    fn drop(&mut self) {
        let map = self.lock();
        for (id, alloc) in map.iter() {
            match alloc.kind {
                Kind::Ram => unsafe {
                    libc::munmap(alloc.ram_ptr as *mut libc::c_void, alloc.size as usize);
                },
                Kind::Vram => {
                    let _ = vram::free(alloc.device, alloc.vram_ptr);
                }
            }
            tracing::debug!(allocation_id = id, "released pooled memory on shutdown");
        }
    }
}

/// Physical RAM the OS says is available right now.
fn available_ram_bytes() -> u64 {
    let mut sys = sysinfo::System::new();
    sys.refresh_memory();
    sys.available_memory()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_allocate_ram_returns_real_pages() {
        let pool = ResourcePool::new(64 * 1024 * 1024, 0);
        assert_eq!(pool.allocate_ram("a1", 1024 * 1024).unwrap(), 1024 * 1024);
        let (ram, _) = pool.reserved();
        assert_eq!(ram, 1024 * 1024);
        assert!(pool.free("a1"));
        assert_eq!(pool.reserved().0, 0);
    }

    #[test]
    fn test_ram_write_read_roundtrip() {
        let pool = ResourcePool::new(16 * 1024 * 1024, 0);
        pool.allocate_ram("a2", 4096).unwrap();
        assert_eq!(pool.write("a2", 8, b"hello cluster").unwrap(), 13);
        assert_eq!(pool.read("a2", 8, 13).unwrap(), b"hello cluster");
        // Untouched pages are zero-filled, i.e. the mapping is real.
        assert_eq!(pool.read("a2", 0, 4).unwrap(), vec![0, 0, 0, 0]);
        pool.free("a2");
    }

    #[test]
    fn test_ram_cap_enforced() {
        let pool = ResourcePool::new(1024 * 1024, 0);
        assert!(pool.allocate_ram("a3", 2 * 1024 * 1024).is_err());
        assert_eq!(pool.reserved().0, 0);
    }

    #[test]
    fn test_bounds_checked() {
        let pool = ResourcePool::new(1024 * 1024, 0);
        pool.allocate_ram("a4", 1024).unwrap();
        assert!(pool.write("a4", 1000, &[0u8; 32]).is_err());
        assert!(pool.read("a4", 1000, 32).is_err());
        assert!(pool.read("a4", u64::MAX, 2).is_err());
        pool.free("a4");
    }

    #[test]
    fn test_duplicate_allocation_rejected() {
        let pool = ResourcePool::new(1024 * 1024, 0);
        pool.allocate_ram("a5", 1024).unwrap();
        assert!(pool.allocate_ram("a5", 1024).is_err());
        pool.free("a5");
    }

    #[test]
    fn test_free_unknown_returns_false() {
        let pool = ResourcePool::new(1024, 0);
        assert!(!pool.free("nope"));
    }

    #[test]
    fn test_unknown_allocation_io_errors() {
        let pool = ResourcePool::new(1024, 0);
        assert!(pool.write("missing", 0, b"x").is_err());
        assert!(pool.read("missing", 0, 1).is_err());
    }
}
