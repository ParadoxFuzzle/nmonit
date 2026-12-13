//! Real VRAM allocation through the CUDA driver API.
//!
//! The agent needs to *hand out* GPU memory, not only report it, so it loads
//! `libcuda.so` at runtime and uses the driver API directly. There is no
//! build-time CUDA dependency: on a node without a driver the loader simply
//! finds nothing and every call returns a clear "no CUDA driver" error.
//!
//! Allocation uses the device's primary context, which is what a bare process
//! (no framework, no runtime API) gets. All CUDA calls are serialised behind
//! one mutex because the current context is thread-local driver state.
//!
//! On NVIDIA Jetson (Orin and friends) VRAM is unified with system RAM, so
//! `cuMemGetInfo` is also the only reliable source for the GPU's memory size —
//! NVML reports `memory.total = [N/A]` on those devices.

use std::collections::HashMap;
use std::ffi::c_void;
use std::ptr::null_mut;
use std::sync::{Mutex, MutexGuard, OnceLock};

type CuResult = i32;
const CUDA_SUCCESS: CuResult = 0;

/// Function pointers resolved from `libcuda.so`. Signatures are the stable
/// `_v2` driver entry points.
struct CudaApi {
    _lib: libloading::Library,
    cu_init: unsafe extern "C" fn(u32) -> CuResult,
    cu_device_get_count: unsafe extern "C" fn(*mut i32) -> CuResult,
    cu_device_get: unsafe extern "C" fn(*mut i32, i32) -> CuResult,
    cu_primary_ctx_retain: unsafe extern "C" fn(*mut *mut c_void, i32) -> CuResult,
    cu_ctx_set_current: unsafe extern "C" fn(*mut c_void) -> CuResult,
    cu_mem_alloc: unsafe extern "C" fn(*mut u64, usize) -> CuResult,
    cu_mem_free: unsafe extern "C" fn(u64) -> CuResult,
    cu_memcpy_htod: unsafe extern "C" fn(u64, *const c_void, usize) -> CuResult,
    cu_memcpy_dtoh: unsafe extern "C" fn(*mut c_void, u64, usize) -> CuResult,
    cu_mem_get_info: unsafe extern "C" fn(*mut usize, *mut usize) -> CuResult,
    contexts: HashMap<i32, *mut c_void>,
}

// The driver hand-allocates these handles in device memory; sharing the
// pointer across threads is serialised by the enclosing mutex, which is the
// same guarantee CUDA gives for a context used from multiple threads.
unsafe impl Send for CudaApi {}

static API: OnceLock<Mutex<Option<CudaApi>>> = OnceLock::new();

fn api() -> MutexGuard<'static, Option<CudaApi>> {
    API.get_or_init(|| Mutex::new(load_api()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

/// Resolve a symbol into a plain function pointer.
unsafe fn sym<T: Copy>(lib: &libloading::Library, name: &[u8]) -> Result<T, String> {
    let symbol = unsafe { lib.get::<T>(name) }
        .map_err(|e| format!("{}: {e}", String::from_utf8_lossy(name)))?;
    Ok(*symbol)
}

fn load_api() -> Option<CudaApi> {
    // "libcuda.so.1" is the runtime driver library; the unversioned name is the
    // development symlink and is tried second for systems that only ship it.
    let lib = ["libcuda.so.1", "libcuda.so"]
        .iter()
        .find_map(|name| unsafe { libloading::Library::new(name) }.ok());

    let lib = match lib {
        Some(lib) => lib,
        None => {
            tracing::debug!("libcuda.so not found; VRAM pooling disabled on this node");
            return None;
        }
    };

    unsafe {
        let api = CudaApi {
            cu_init: sym(&lib, b"cuInit\0").ok()?,
            cu_device_get_count: sym(&lib, b"cuDeviceGetCount\0").ok()?,
            cu_device_get: sym(&lib, b"cuDeviceGet\0").ok()?,
            cu_primary_ctx_retain: sym(&lib, b"cuDevicePrimaryCtxRetain\0").ok()?,
            cu_ctx_set_current: sym(&lib, b"cuCtxSetCurrent\0").ok()?,
            cu_mem_alloc: sym(&lib, b"cuMemAlloc_v2\0").ok()?,
            cu_mem_free: sym(&lib, b"cuMemFree_v2\0").ok()?,
            cu_memcpy_htod: sym(&lib, b"cuMemcpyHtoD_v2\0").ok()?,
            cu_memcpy_dtoh: sym(&lib, b"cuMemcpyDtoH_v2\0").ok()?,
            cu_mem_get_info: sym(&lib, b"cuMemGetInfo_v2\0").ok()?,
            contexts: HashMap::new(),
            _lib: lib,
        };
        if (api.cu_init)(0) != CUDA_SUCCESS {
            tracing::warn!("cuInit failed; VRAM pooling disabled on this node");
            return None;
        }
        tracing::info!("CUDA driver API loaded; VRAM pooling available");
        Some(api)
    }
}

impl CudaApi {
    /// Make `device`'s primary context current on this thread.
    fn ensure_context(&mut self, device: i32) -> Result<(), String> {
        if let Some(&ctx) = self.contexts.get(&device)
            && unsafe { (self.cu_ctx_set_current)(ctx) } == CUDA_SUCCESS
        {
            return Ok(());
        }
        let mut dev: i32 = 0;
        if unsafe { (self.cu_device_get)(&mut dev, device) } != CUDA_SUCCESS {
            return Err(format!("no CUDA device at index {device}"));
        }
        let mut ctx: *mut c_void = null_mut();
        if unsafe { (self.cu_primary_ctx_retain)(&mut ctx, dev) } != CUDA_SUCCESS {
            return Err(format!("cuDevicePrimaryCtxRetain failed for GPU {device}"));
        }
        if unsafe { (self.cu_ctx_set_current)(ctx) } != CUDA_SUCCESS {
            return Err(format!("cuCtxSetCurrent failed for GPU {device}"));
        }
        self.contexts.insert(device, ctx);
        Ok(())
    }
}

fn with_api<T>(f: impl FnOnce(&mut CudaApi) -> Result<T, String>) -> Result<T, String> {
    let mut guard = api();
    let api = guard
        .as_mut()
        .ok_or_else(|| "CUDA driver (libcuda.so) is not available on this node".to_string())?;
    f(api)
}

/// True when this node can allocate VRAM.
pub fn available() -> bool {
    api().is_some()
}

/// Number of CUDA devices reported by the driver.
pub fn device_count() -> Result<i32, String> {
    with_api(|a| {
        let mut count: i32 = 0;
        if unsafe { (a.cu_device_get_count)(&mut count) } != CUDA_SUCCESS {
            return Err("cuDeviceGetCount failed".to_string());
        }
        Ok(count)
    })
}

/// `(free_bytes, total_bytes)` for a device, straight from the driver.
///
/// This is the authoritative source on Jetson-class hardware where the GPU
/// shares physical memory with the CPU and NVML cannot report a VRAM size.
pub fn memory_info(device: i32) -> Result<(u64, u64), String> {
    with_api(|a| {
        a.ensure_context(device)?;
        let mut free: usize = 0;
        let mut total: usize = 0;
        if unsafe { (a.cu_mem_get_info)(&mut free, &mut total) } != CUDA_SUCCESS {
            return Err(format!("cuMemGetInfo failed for GPU {device}"));
        }
        Ok((free as u64, total as u64))
    })
}

/// Allocate `size` bytes of real device memory and return the device pointer.
pub fn allocate(device: i32, size: u64) -> Result<u64, String> {
    if size == 0 {
        return Err("size_bytes must be > 0".to_string());
    }
    with_api(|a| {
        a.ensure_context(device)?;
        let mut ptr: u64 = 0;
        let rc = unsafe { (a.cu_mem_alloc)(&mut ptr, size as usize) };
        if rc != CUDA_SUCCESS {
            return Err(format!(
                "cuMemAlloc of {size} bytes on GPU {device} failed (CUDA error {rc})"
            ));
        }
        Ok(ptr)
    })
}

/// Release device memory back to the GPU.
pub fn free(device: i32, ptr: u64) -> Result<(), String> {
    with_api(|a| {
        a.ensure_context(device)?;
        let rc = unsafe { (a.cu_mem_free)(ptr) };
        if rc != CUDA_SUCCESS {
            return Err(format!(
                "cuMemFree on GPU {device} failed (CUDA error {rc})"
            ));
        }
        Ok(())
    })
}

/// Copy host bytes into device memory at `offset`.
pub fn write(device: i32, ptr: u64, offset: u64, data: &[u8]) -> Result<(), String> {
    with_api(|a| {
        a.ensure_context(device)?;
        let rc =
            unsafe { (a.cu_memcpy_htod)(ptr + offset, data.as_ptr() as *const c_void, data.len()) };
        if rc != CUDA_SUCCESS {
            return Err(format!("cuMemcpyHtoD failed (CUDA error {rc})"));
        }
        Ok(())
    })
}

/// Copy `len` bytes out of device memory at `offset`.
pub fn read(device: i32, ptr: u64, offset: u64, len: usize) -> Result<Vec<u8>, String> {
    let mut buf = vec![0u8; len];
    with_api(|a| {
        a.ensure_context(device)?;
        let rc = unsafe { (a.cu_memcpy_dtoh)(buf.as_mut_ptr() as *mut c_void, ptr + offset, len) };
        if rc != CUDA_SUCCESS {
            return Err(format!("cuMemcpyDtoH failed (CUDA error {rc})"));
        }
        Ok(())
    })?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_available_does_not_panic_without_gpu() {
        let _ = available();
    }

    #[test]
    fn test_allocate_rejects_zero_size() {
        assert!(allocate(0, 0).is_err());
    }

    #[test]
    fn test_memory_info_errors_when_no_driver() {
        // Either the driver is missing (error) or present (values), never a panic.
        if !available() {
            assert!(memory_info(0).is_err());
        }
    }
}
