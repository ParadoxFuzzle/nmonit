//! CPU and memory enforcement for tasks, using cgroup v2.
//!
//! A task is placed on a node because it fits the node's free CPU and RAM. That
//! placement is only meaningful if the task is actually held to those numbers,
//! so each task gets its own cgroup under `--cgroup-root` with:
//!
//! - `cpu.max` — `<cores × 100ms> 100ms`, the cgroup v2 CPU bandwidth limit.
//! - `memory.max` — the scheduled RAM budget.
//! - `memory.swap.max = 0`, so the task cannot exceed its budget through swap.
//!
//! Creating cgroups needs a delegated subtree. With the shipped systemd unit
//! (`Delegate=yes`) the agent owns its slice; when the agent runs as an
//! unprivileged user without delegation, setup fails and the task runs
//! unthrottled unless `--require-limits` is set.

use std::path::{Path, PathBuf};

/// Default cgroup root owned by the agent.
pub const DEFAULT_CGROUP_ROOT: &str = "/sys/fs/cgroup/nmonit";

/// Resource limits a task was scheduled with.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Limits {
    /// Fractional CPU cores, e.g. 1.5.
    pub cpu_cores: f64,
    /// RAM budget in bytes.
    pub memory_bytes: u64,
}

impl Limits {
    /// True when the task asked for at least one limit.
    pub fn is_set(&self) -> bool {
        self.cpu_cores > 0.0 || self.memory_bytes > 0
    }

    /// `cpu.max` value for these limits, or None when no CPU limit was set.
    ///
    /// cgroup v2 expresses CPU bandwidth as "quota period" in microseconds.
    /// One core is one full period.
    pub fn cpu_max(&self) -> Option<String> {
        if self.cpu_cores <= 0.0 || !self.cpu_cores.is_finite() {
            return None;
        }
        let quota = (self.cpu_cores * 100_000.0).round().max(1_000.0) as u64;
        Some(format!("{quota} 100000"))
    }

    /// `memory.max` value, or None when no memory limit was set.
    pub fn memory_max(&self) -> Option<String> {
        if self.memory_bytes == 0 {
            None
        } else {
            Some(self.memory_bytes.to_string())
        }
    }
}

/// One task's cgroup directory.
#[derive(Debug)]
pub struct TaskCgroup {
    path: PathBuf,
}

impl TaskCgroup {
    /// Create the cgroup and apply the limits. Returns an error with a
    /// human-readable reason when the subtree is not writable.
    pub fn create(root: &Path, task_id: &str, limits: Limits) -> Result<Self, String> {
        if !limits.is_set() {
            return Err("task requested no CPU or memory limits".to_string());
        }
        if !cgroup_v2_available() {
            return Err("cgroup v2 is not mounted; cannot enforce task limits".to_string());
        }

        std::fs::create_dir_all(root).map_err(|e| {
            format!(
                "cannot create cgroup root {}: {e} — the agent needs a delegated cgroup root \
                 (see Delegate=yes in deploy/systemd/compute-agent.service)",
                root.display()
            )
        })?;
        enable_controllers(root)?;

        let dir = root.join(sanitize(task_id));
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("cannot create cgroup {}: {e}", dir.display()))?;

        let cgroup = TaskCgroup { path: dir };
        if let Some(value) = limits.cpu_max() {
            cgroup.write("cpu.max", &value)?;
        }
        if let Some(value) = limits.memory_max() {
            cgroup.write("memory.max", &value)?;
            // Without this a task can blow past memory.max through swap.
            cgroup.write("memory.swap.max", "0")?;
        }
        Ok(cgroup)
    }

    /// Move a process into the cgroup.
    pub fn attach(&self, pid: i32) -> Result<(), String> {
        self.write("cgroup.procs", &pid.to_string())
    }

    /// Remove the cgroup. Safe to call after the task exits; a cgroup with live
    /// processes is left in place by the kernel and cleaned up on the next boot.
    pub fn destroy(self) {
        if let Err(err) = std::fs::remove_dir(&self.path) {
            tracing::debug!(
                path = %self.path.display(),
                error = %err,
                "could not remove task cgroup"
            );
        }
    }

    /// Path of the cgroup directory (for logging and tests).
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn write(&self, file: &str, value: &str) -> Result<(), String> {
        let path = self.path.join(file);
        std::fs::write(&path, value).map_err(|e| format!("write {} = {value}: {e}", path.display()))
    }
}

/// Enable the cpu and memory controllers for `root`'s children.
///
/// A newly created cgroup exposes no controllers to its children, so without
/// this `cpu.max` and `memory.max` would not exist in the task's cgroup. This is
/// skipped for controllers the kernel did not delegate to us, so a partial
/// delegation still enforces whatever it can.
fn enable_controllers(root: &Path) -> Result<(), String> {
    let Ok(available) = std::fs::read_to_string(root.join("cgroup.controllers")) else {
        // Not a cgroup directory (the write below reports the real error).
        return Ok(());
    };
    let enable: Vec<String> = ["cpu", "memory"]
        .into_iter()
        .filter(|name| available.split_whitespace().any(|c| c == *name))
        .map(|name| format!("+{name}"))
        .collect();
    if enable.is_empty() {
        return Ok(());
    }

    let value = enable.join(" ");
    std::fs::write(root.join("cgroup.subtree_control"), &value).map_err(|e| {
        format!(
            "cannot enable {value} in {}: {e} — the agent needs a delegated cgroup root \
             (see Delegate=yes in deploy/systemd/compute-agent.service)",
            root.display()
        )
    })
}

/// True when the kernel exposes a cgroup v2 hierarchy.
pub fn cgroup_v2_available() -> bool {
    Path::new("/sys/fs/cgroup/cgroup.controllers").exists()
}

/// Make a task ID safe to use as a single path component.
fn sanitize(task_id: &str) -> String {
    let cleaned: String = task_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    cleaned.trim_matches('_').chars().take(64).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cpu_max_formats_quota_and_period() {
        let limits = Limits {
            cpu_cores: 1.5,
            memory_bytes: 0,
        };
        assert_eq!(limits.cpu_max().as_deref(), Some("150000 100000"));
    }

    #[test]
    fn test_cpu_max_ignores_nonsense_cores() {
        for cores in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            let limits = Limits {
                cpu_cores: cores,
                memory_bytes: 0,
            };
            assert_eq!(limits.cpu_max(), None, "cores {cores} should be ignored");
        }
    }

    #[test]
    fn test_cpu_max_has_a_floor() {
        let limits = Limits {
            cpu_cores: 0.001,
            memory_bytes: 0,
        };
        // 0.001 * 100000 = 100, which cgroup v2 accepts, but the kernel rejects
        // quotas below 1000us on some versions; the floor keeps it valid.
        assert_eq!(limits.cpu_max().as_deref(), Some("1000 100000"));
    }

    #[test]
    fn test_memory_max_formats_bytes() {
        let limits = Limits {
            cpu_cores: 0.0,
            memory_bytes: 512 * 1024 * 1024,
        };
        assert_eq!(limits.memory_max().as_deref(), Some("536870912"));
        assert_eq!(Limits::default().memory_max(), None);
    }

    #[test]
    fn test_is_set() {
        assert!(!Limits::default().is_set());
        assert!(
            Limits {
                cpu_cores: 1.0,
                memory_bytes: 0
            }
            .is_set()
        );
        assert!(
            Limits {
                cpu_cores: 0.0,
                memory_bytes: 1024
            }
            .is_set()
        );
    }

    #[test]
    fn test_sanitize_task_id() {
        assert_eq!(
            sanitize("273ecc16-6902-4393-b6da-367a73c5fe10"),
            "273ecc16-6902-4393-b6da-367a73c5fe10"
        );
        assert_eq!(sanitize("../../etc/passwd"), "etc_passwd");
        assert_eq!(sanitize("a/b c"), "a_b_c");
        assert!(sanitize(&"x".repeat(200)).len() <= 64);
    }

    #[test]
    fn test_create_rejects_unlimited_tasks() {
        let err = TaskCgroup::create(Path::new("/nonexistent"), "task", Limits::default());
        assert!(err.is_err());
    }

    #[test]
    fn test_create_reports_unwritable_root() {
        // A root we cannot create directories under must produce an actionable
        // error rather than panicking.
        if !cgroup_v2_available() {
            return;
        }
        let err = TaskCgroup::create(
            Path::new("/proc/definitely/not/writable"),
            "task",
            Limits {
                cpu_cores: 1.0,
                memory_bytes: 1024,
            },
        )
        .unwrap_err();
        assert!(
            err.contains("delegated cgroup root") || err.contains("cannot create cgroup"),
            "unexpected error: {err}"
        );
    }
}
