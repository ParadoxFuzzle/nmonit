//! Task execution: this is how a node's CPU is actually used by the cluster.
//!
//! The control plane asks the agent to run a command; the agent starts it as a
//! child process, captures stdout/stderr, and tracks it until it exits. Tasks
//! inherit the GPU set the control plane reserved for them through
//! `CUDA_VISIBLE_DEVICES`, so GPU work lands on the right device.
//!
//! Tasks run as native processes. `container_image` is accepted for
//! compatibility but not used: there is no container runtime in this build, and
//! pretending otherwise would be worse than saying so. It is logged instead.
//!
//! A task that asked for CPU or RAM is placed in its own cgroup before it runs,
//! so the resources it was scheduled with are the resources it gets. When the
//! cgroup cannot be created the task still runs (unless `--require-limits`), and
//! `TaskStatus.limits_enforced` reports that it went unthrottled.

use crate::compute::v1::{TaskSpec, TaskState, TaskStatus};
use crate::limits::{self, Limits, TaskCgroup};
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use tokio::io::AsyncReadExt;
use tokio::sync::Mutex as AsyncMutex;

/// Per-stream capture cap, so a chatty task cannot exhaust agent memory.
pub const MAX_CAPTURE_BYTES: usize = 1 << 20;

struct TaskEntry {
    task_id: String,
    state: i32,
    exit_code: i32,
    started_at_ns: u64,
    finished_at_ns: u64,
    error: String,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    truncated: bool,
    cancelled: bool,
    /// Whether the task is actually held to its scheduled CPU/RAM.
    limits_enforced: bool,
    /// Fires when the control plane asks for the task to be killed.
    kill: Option<tokio::sync::oneshot::Sender<()>>,
}

impl TaskEntry {
    fn running(task_id: String) -> Self {
        Self {
            task_id,
            state: TaskState::Running as i32,
            exit_code: 0,
            started_at_ns: now_ns(),
            finished_at_ns: 0,
            error: String::new(),
            stdout: Vec::new(),
            stderr: Vec::new(),
            truncated: false,
            cancelled: false,
            limits_enforced: false,
            kill: None,
        }
    }

    fn is_active(&self) -> bool {
        self.state == TaskState::Running as i32 || self.state == TaskState::Pending as i32
    }

    fn to_status(&self, node_id: &str) -> TaskStatus {
        TaskStatus {
            task_id: self.task_id.clone(),
            state: self.state,
            utilization: None,
            started_at_ns: self.started_at_ns as i64,
            error_message: self.error.clone(),
            exit_code: self.exit_code,
            finished_at_ns: self.finished_at_ns as i64,
            node_id: node_id.to_string(),
            limits_enforced: self.limits_enforced,
        }
    }
}

/// Registry of processes running on this node.
pub struct TaskRunner {
    tasks: Mutex<HashMap<String, Arc<AsyncMutex<TaskEntry>>>>,
    /// cgroup v2 root the agent owns for task limits.
    cgroup_root: PathBuf,
    /// Refuse to run tasks whose limits cannot be enforced.
    require_limits: bool,
}

impl Default for TaskRunner {
    fn default() -> Self {
        Self::new(PathBuf::from(limits::DEFAULT_CGROUP_ROOT), false)
    }
}

impl TaskRunner {
    pub fn new(cgroup_root: PathBuf, require_limits: bool) -> Self {
        Self {
            tasks: Mutex::new(HashMap::new()),
            cgroup_root,
            require_limits,
        }
    }

    fn entry(&self, task_id: &str) -> Option<Arc<AsyncMutex<TaskEntry>>> {
        self.tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(task_id)
            .cloned()
    }

    /// Start a task. Returns an error if it is already running or cannot spawn.
    pub async fn start(&self, spec: &TaskSpec) -> Result<(), String> {
        if spec.command.is_empty() {
            return Err("command must contain at least the program to run".to_string());
        }
        if spec.task_id.is_empty() {
            return Err("task_id must not be empty".to_string());
        }
        let task_id = spec.task_id.clone();

        if let Some(existing) = self.entry(&task_id) {
            // try_lock: never block the gRPC handler on a task that is mid-update.
            if let Ok(guard) = existing.try_lock()
                && guard.is_active()
            {
                return Err(format!("task {task_id} is already running on this node"));
            }
        }

        if !spec.container_image.is_empty() {
            tracing::warn!(
                task_id = %task_id,
                image = %spec.container_image,
                "container_image is ignored: tasks run as native processes on this build"
            );
        }

        // Put the task in its own cgroup *before* it runs, so nothing it does
        // escapes the limits it was scheduled with.
        let limits = scheduled_limits(spec);
        let cgroup = if limits.is_set() {
            match TaskCgroup::create(&self.cgroup_root, &task_id, limits) {
                Ok(cgroup) => Some(cgroup),
                Err(err) if self.require_limits => {
                    return Err(format!(
                        "refusing to run task {task_id} without enforced limits: {err}"
                    ));
                }
                Err(err) => {
                    tracing::warn!(
                        task_id = %task_id,
                        error = %err,
                        "task limits not enforced; running unthrottled"
                    );
                    None
                }
            }
        } else {
            None
        };

        let program = spec.command[0].clone();
        let mut cmd = tokio::process::Command::new(&program);
        cmd.args(&spec.command[1..]);
        cmd.envs(spec.env.iter());
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        // Only the GPUs reserved for this task are visible to it.
        if !spec.gpu_handles.is_empty() {
            let mut devices: Vec<String> = spec
                .gpu_handles
                .iter()
                .map(|g| g.gpu_device_index.max(0).to_string())
                .collect();
            devices.sort();
            devices.dedup();
            cmd.env("CUDA_VISIBLE_DEVICES", devices.join(","));
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to start {}: {e}", program))?;
        let pid = child.id();

        let mut limits_enforced = false;
        if let Some(cgroup) = &cgroup {
            match pid.map(|pid| cgroup.attach(pid as i32)) {
                Some(Ok(())) => {
                    limits_enforced = true;
                    tracing::debug!(
                        task_id = %task_id,
                        cgroup = %cgroup.path().display(),
                        "task moved into its cgroup"
                    );
                }
                Some(Err(err)) => tracing::warn!(
                    task_id = %task_id,
                    error = %err,
                    "could not move task into its cgroup; running unthrottled"
                ),
                None => tracing::warn!(
                    task_id = %task_id,
                    "task exited before its cgroup could be set"
                ),
            }
        }

        let mut running = TaskEntry::running(task_id.clone());
        running.limits_enforced = limits_enforced;
        let entry = Arc::new(AsyncMutex::new(running));
        let (kill_tx, kill_rx) = tokio::sync::oneshot::channel::<()>();
        entry.lock().await.kill = Some(kill_tx);

        if let Some(stdout) = child.stdout.take() {
            let capture = entry.clone();
            tokio::spawn(async move { pump(stdout, capture, true).await });
        }
        if let Some(stderr) = child.stderr.take() {
            let capture = entry.clone();
            tokio::spawn(async move { pump(stderr, capture, false).await });
        }

        {
            let mut map = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(task_id.clone(), entry.clone());
        }

        // Waiter: owns the child, records the exit status, then tears down the
        // cgroup (a cgroup with live processes cannot be removed anyway).
        let waiter = entry.clone();
        tokio::spawn(async move {
            let status = child.wait().await;
            if let Some(cgroup) = cgroup {
                cgroup.destroy();
            }
            let mut e = waiter.lock().await;
            e.finished_at_ns = now_ns();
            let cancelled = e.cancelled;
            match status {
                Ok(status) => {
                    // A process killed by a signal has no exit code, so report
                    // it the way a shell does (128 + signal number): a cgroup
                    // OOM kill shows up as 137 rather than a bare -1.
                    e.exit_code = match status.code() {
                        Some(code) => code,
                        None => {
                            use std::os::unix::process::ExitStatusExt;
                            128 + status.signal().unwrap_or(0)
                        }
                    };
                    if cancelled {
                        e.state = TaskState::Cancelled as i32;
                        e.error = "cancelled by control plane".to_string();
                    } else if status.success() {
                        e.state = TaskState::Completed as i32;
                    } else {
                        e.state = TaskState::Failed as i32;
                        e.error = format!("process exited with code {}", e.exit_code);
                    }
                }
                Err(err) => {
                    e.state = TaskState::Failed as i32;
                    e.error = format!("failed to wait for task: {err}");
                }
            }
        });

        // Killer: separate from the waiter so `child.wait()` keeps exclusive
        // ownership of the child handle. SIGKILL on the direct child.
        let marker = entry.clone();
        tokio::spawn(async move {
            if kill_rx.await.is_ok() {
                if let Some(pid) = pid {
                    unsafe { libc::kill(pid as i32, libc::SIGKILL) };
                }
                marker.lock().await.cancelled = true;
            }
        });

        tracing::info!(
            task_id = %task_id,
            command = ?spec.command,
            cpu_cores = limits.cpu_cores,
            memory_bytes = limits.memory_bytes,
            limits_enforced,
            "task started on this node"
        );
        Ok(())
    }

    /// Live state of a task on this node.
    pub async fn status(&self, task_id: &str, node_id: &str) -> Result<TaskStatus, String> {
        let entry = self
            .entry(task_id)
            .ok_or_else(|| format!("task {task_id} is not known on this node"))?;
        let guard = entry.lock().await;
        Ok(guard.to_status(node_id))
    }

    /// Captured output of a task, truncated to `max_bytes` per stream.
    pub async fn output(
        &self,
        task_id: &str,
        max_bytes: usize,
    ) -> Result<(String, String, bool), String> {
        let entry = self
            .entry(task_id)
            .ok_or_else(|| format!("task {task_id} is not known on this node"))?;
        let guard = entry.lock().await;
        let (stdout, cut_a) = truncate_utf8(&guard.stdout, max_bytes);
        let (stderr, cut_b) = truncate_utf8(&guard.stderr, max_bytes);
        Ok((stdout, stderr, guard.truncated || cut_a || cut_b))
    }

    /// Ask a running task to stop.
    pub async fn cancel(&self, task_id: &str) -> Result<(), String> {
        let entry = self
            .entry(task_id)
            .ok_or_else(|| format!("task {task_id} is not known on this node"))?;
        let mut guard = entry.lock().await;
        if !guard.is_active() {
            return Err(format!("task {task_id} is not running"));
        }
        if let Some(kill) = guard.kill.take() {
            let _ = kill.send(());
        }
        Ok(())
    }

    /// Snapshot of every known task, sent with heartbeats so the control plane
    /// sees live per-task state without polling.
    pub async fn snapshot(&self, node_id: &str) -> Vec<TaskStatus> {
        let entries: Vec<Arc<AsyncMutex<TaskEntry>>> = self
            .tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();
        let mut out = Vec::with_capacity(entries.len());
        for entry in entries {
            if let Ok(guard) = entry.try_lock() {
                out.push(guard.to_status(node_id));
            }
        }
        out
    }
}

/// The CPU/RAM limits a task was scheduled with, from its requirements.
fn scheduled_limits(spec: &TaskSpec) -> Limits {
    spec.requirements
        .as_ref()
        .map(|req| Limits {
            cpu_cores: req.cpu_cores as f64,
            memory_bytes: req.memory_bytes,
        })
        .unwrap_or_default()
}

/// Drain a pipe into the task's capture buffer without exceeding the cap.
async fn pump<R: AsyncReadExt + Unpin>(
    mut reader: R,
    entry: Arc<AsyncMutex<TaskEntry>>,
    stdout: bool,
) {
    let mut buf = [0u8; 8192];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => {
                let mut e = entry.lock().await;
                let dst = if stdout { &mut e.stdout } else { &mut e.stderr };
                if dst.len() + n > MAX_CAPTURE_BYTES {
                    let room = MAX_CAPTURE_BYTES.saturating_sub(dst.len());
                    dst.extend_from_slice(&buf[..room]);
                    e.truncated = true;
                } else {
                    dst.extend_from_slice(&buf[..n]);
                }
            }
            Err(_) => break,
        }
    }
}

fn truncate_utf8(bytes: &[u8], max: usize) -> (String, bool) {
    let max = if max == 0 { MAX_CAPTURE_BYTES } else { max };
    let cut = bytes.len() > max;
    let slice = if cut { &bytes[..max] } else { bytes };
    // Lossy conversion keeps partial multi-byte characters readable.
    (String::from_utf8_lossy(slice).into_owned(), cut)
}

fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(cmd: &[&str]) -> TaskSpec {
        TaskSpec {
            task_id: "t1".into(),
            command: cmd.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    async fn wait_done(runner: &TaskRunner, id: &str) -> TaskStatus {
        for _ in 0..100 {
            let status = runner.status(id, "node-a").await.unwrap();
            if status.state != TaskState::Running as i32 {
                return status;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("task did not finish");
    }

    #[tokio::test]
    async fn test_runs_command_and_captures_output() {
        let runner = TaskRunner::default();
        runner.start(&spec(&["echo", "pooled cpu"])).await.unwrap();
        let status = wait_done(&runner, "t1").await;
        assert_eq!(status.state, TaskState::Completed as i32);
        assert_eq!(status.exit_code, 0);
        assert_eq!(status.node_id, "node-a");
        let (out, _, _) = runner.output("t1", 0).await.unwrap();
        assert_eq!(out.trim(), "pooled cpu");
    }

    #[tokio::test]
    async fn test_failure_exit_code_recorded() {
        let runner = TaskRunner::default();
        runner.start(&spec(&["false"])).await.unwrap();
        let status = wait_done(&runner, "t1").await;
        assert_eq!(status.state, TaskState::Failed as i32);
        assert_ne!(status.exit_code, 0);
    }

    #[tokio::test]
    async fn test_env_is_passed_through() {
        let runner = TaskRunner::default();
        let mut s = spec(&["sh", "-c", "printf %s \"$NMONIT_MARKER\""]);
        s.env.insert("NMONIT_MARKER".into(), "from-cluster".into());
        runner.start(&s).await.unwrap();
        wait_done(&runner, "t1").await;
        let (out, _, _) = runner.output("t1", 0).await.unwrap();
        assert_eq!(out, "from-cluster");
    }

    #[tokio::test]
    async fn test_duplicate_running_task_rejected() {
        let runner = TaskRunner::default();
        runner.start(&spec(&["sleep", "2"])).await.unwrap();
        let err = runner.start(&spec(&["sleep", "2"])).await.unwrap_err();
        assert!(err.contains("already running"), "got: {err}");
        runner.cancel("t1").await.unwrap();
    }

    #[tokio::test]
    async fn test_cancel_marks_task_cancelled() {
        let runner = TaskRunner::default();
        runner.start(&spec(&["sleep", "30"])).await.unwrap();
        runner.cancel("t1").await.unwrap();
        let status = wait_done(&runner, "t1").await;
        assert_eq!(status.state, TaskState::Cancelled as i32);
    }

    #[tokio::test]
    async fn test_unknown_task_is_reported() {
        let runner = TaskRunner::default();
        assert!(runner.status("nope", "n").await.is_err());
        assert!(runner.output("nope", 0).await.is_err());
        assert!(runner.cancel("nope").await.is_err());
    }

    #[tokio::test]
    async fn test_empty_command_rejected() {
        let runner = TaskRunner::default();
        let mut s = spec(&["echo"]);
        s.command.clear();
        assert!(runner.start(&s).await.is_err());
    }

    #[tokio::test]
    async fn test_signal_death_reports_128_plus_signal() {
        let runner = TaskRunner::default();
        // SIGKILL ourselves from inside the task.
        runner
            .start(&spec(&["sh", "-c", "kill -9 $$"]))
            .await
            .unwrap();
        let status = wait_done(&runner, "t1").await;
        assert_eq!(status.state, TaskState::Failed as i32);
        assert_eq!(status.exit_code, 137);
    }

    #[tokio::test]
    async fn test_unlimited_task_reports_limits_not_enforced() {
        let runner = TaskRunner::default();
        runner.start(&spec(&["true"])).await.unwrap();
        let status = wait_done(&runner, "t1").await;
        assert!(!status.limits_enforced);
    }

    #[tokio::test]
    async fn test_limited_task_falls_back_when_cgroup_is_unwritable() {
        // No delegated cgroup here: the task still runs, and the status says so.
        let runner = TaskRunner::new(PathBuf::from("/proc/definitely/not/writable"), false);
        let mut s = spec(&["true"]);
        s.requirements = Some(crate::compute::v1::ResourceRequirements {
            cpu_cores: 1.0,
            memory_bytes: 64 << 20,
            ..Default::default()
        });
        runner.start(&s).await.unwrap();
        let status = wait_done(&runner, "t1").await;
        assert!(!status.limits_enforced);
        assert_eq!(status.state, TaskState::Completed as i32);
    }

    #[tokio::test]
    async fn test_require_limits_refuses_unenforceable_task() {
        let runner = TaskRunner::new(PathBuf::from("/proc/definitely/not/writable"), true);
        let mut s = spec(&["true"]);
        s.requirements = Some(crate::compute::v1::ResourceRequirements {
            memory_bytes: 64 << 20,
            ..Default::default()
        });
        let err = runner.start(&s).await.unwrap_err();
        assert!(err.contains("without enforced limits"), "got: {err}");
        // Nothing was started.
        assert!(runner.status("t1", "n").await.is_err());
    }

    #[test]
    fn test_scheduled_limits_read_requirements() {
        assert_eq!(scheduled_limits(&spec(&["true"])), Limits::default());

        let mut s = spec(&["true"]);
        s.requirements = Some(crate::compute::v1::ResourceRequirements {
            cpu_cores: 0.5,
            memory_bytes: 1 << 30,
            ..Default::default()
        });
        assert_eq!(
            scheduled_limits(&s),
            Limits {
                cpu_cores: 0.5,
                memory_bytes: 1 << 30
            }
        );
    }

    #[test]
    fn test_truncate_utf8() {
        assert_eq!(truncate_utf8(b"hello", 0).0, "hello");
        assert!(truncate_utf8(b"hello", 2).1);
        assert_eq!(truncate_utf8(b"hello", 2).0, "he");
    }
}
