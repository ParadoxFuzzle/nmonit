use crate::Args;
/// GPU discovery and utilization.
///
/// Uses NVIDIA NVML (via nvml-wrapper) for NVIDIA GPUs.
/// AMD and Intel GPU support will be added in future versions.
use crate::compute::v1::{GpuResources, GpuUtilization};
use std::sync::OnceLock;

/// Lazily-initialized NVML instance, created once and reused.
static NVML: OnceLock<Option<nvml_wrapper::Nvml>> = OnceLock::new();

fn get_nvml() -> Option<&'static nvml_wrapper::Nvml> {
    NVML.get_or_init(|| match nvml_wrapper::Nvml::init() {
        Ok(nvml) => {
            tracing::debug!("NVML initialized successfully");
            Some(nvml)
        }
        Err(e) => {
            tracing::debug!("NVML initialization failed: {e}");
            None
        }
    })
    .as_ref()
}

/// Discover all GPUs available on this node.
pub async fn discover_gpus(args: &Args) -> anyhow::Result<Vec<GpuResources>> {
    if let Some(count) = args.mock_gpu_count {
        let mut gpus = Vec::with_capacity(count);
        for i in 0..count {
            gpus.push(GpuResources {
                index: i as i32,
                vendor: "nvidia".into(),
                model: "Mock RTX 4090".into(),
                vram_bytes: 24 * 1024 * 1024 * 1024,
                ..Default::default()
            });
        }
        return Ok(gpus);
    }

    let gpus = discover_nvidia_gpus();
    if gpus.is_empty() {
        tracing::debug!("no NVIDIA GPUs found on this node");
    }
    Ok(gpus)
}

/// Probe NVIDIA GPUs using NVML.
fn discover_nvidia_gpus() -> Vec<GpuResources> {
    let nvml = match get_nvml() {
        Some(nvml) => nvml,
        None => return vec![],
    };

    let device_count = match nvml.device_count() {
        Ok(c) => c,
        Err(e) => {
            tracing::debug!("NVML device count query failed: {e}");
            return vec![];
        }
    };

    let mut gpus = Vec::with_capacity(device_count as usize);

    for i in 0..device_count {
        let device = match nvml.device_by_index(i) {
            Ok(d) => d,
            Err(e) => {
                tracing::warn!("failed to open GPU {i}: {e}");
                continue;
            }
        };

        let name = device
            .name()
            .unwrap_or_else(|_| "Unknown NVIDIA GPU".into());
        // NVML cannot report VRAM on unified-memory devices (a Jetson Orin
        // answers "N/A"), so fall back to the CUDA driver for the size. The
        // device is kept either way: dropping it would hide the whole GPU from
        // the cluster, which is what used to happen on Jetson nodes.
        let vram_bytes = match device.memory_info() {
            Ok(m) => m.total,
            Err(e) => match crate::vram::memory_info(i as i32) {
                Ok((_, total)) => {
                    tracing::debug!(
                        "NVML has no memory size for GPU {i} ({e}); CUDA reports {total} bytes"
                    );
                    total
                }
                Err(_) => {
                    tracing::warn!("GPU {i} has no reportable VRAM size; advertising 0 bytes");
                    0
                }
            },
        };

        gpus.push(GpuResources {
            index: i as i32,
            vendor: "nvidia".into(),
            model: name,
            vram_bytes,
            ..Default::default()
        });
    }

    gpus
}

/// Collect current GPU utilization for heartbeat reporting.
pub fn collect_gpu_utilization() -> Vec<GpuUtilization> {
    let nvml = match get_nvml() {
        Some(nvml) => nvml,
        None => return vec![],
    };

    let device_count = match nvml.device_count() {
        Ok(c) => c,
        Err(_) => return vec![],
    };

    let mut gpus = Vec::with_capacity(device_count as usize);

    for i in 0..device_count {
        let device = match nvml.device_by_index(i) {
            Ok(d) => d,
            Err(_) => continue,
        };

        let utilization = device.utilization_rates().ok();
        let mem_info = device.memory_info().ok();
        let temperature = device
            .temperature(nvml_wrapper::enum_wrappers::device::TemperatureSensor::Gpu)
            .ok();
        let power = device.power_usage().ok();
        let power_limit = device.power_management_limit().ok();
        let clock = device
            .clock_info(nvml_wrapper::enum_wrappers::device::Clock::Graphics)
            .ok();
        let mem_clock = device
            .clock_info(nvml_wrapper::enum_wrappers::device::Clock::Memory)
            .ok();

        // Use as_ref() to avoid moving utilization for the second field access.
        let gpu_pct = utilization.as_ref().map(|u| u.gpu as f64).unwrap_or(0.0);
        let mut mem_pct = utilization.as_ref().map(|u| u.memory as f64).unwrap_or(0.0);

        // Unified-memory GPUs have no NVML VRAM figures; ask the driver.
        let (vram_used, vram_total) = match mem_info {
            Some(m) => (m.used, m.total),
            None => crate::vram::memory_info(i as i32)
                .map(|(free, total)| (total.saturating_sub(free), total))
                .unwrap_or((0, 0)),
        };
        if mem_pct == 0.0 && vram_total > 0 && vram_used > 0 {
            mem_pct = (vram_used as f64 / vram_total as f64) * 100.0;
        }

        gpus.push(GpuUtilization {
            index: i as i32,
            gpu_percent: gpu_pct,
            memory_percent: mem_pct,
            vram_used_bytes: vram_used,
            vram_total_bytes: vram_total,
            temperature_celsius: temperature.map(|t| t as i32).unwrap_or(0),
            power_draw_watts: (power.unwrap_or(0) / 1000) as i64,
            power_limit_watts: (power_limit.unwrap_or(0) / 1000) as i64,
            clock_mhz: clock.unwrap_or(0) as i64,
            memory_clock_mhz: mem_clock.unwrap_or(0) as i64,
            ..Default::default()
        });
    }

    gpus
}
