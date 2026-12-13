/// Distributed Compute Fabric — Node Agent
///
/// Runs on every node in the cluster. Phase 1 responsibilities:
/// - Hardware resource discovery and reporting
/// - Heartbeat / health reporting to control plane
/// - GPU inventory and utilization reporting
///
/// Higher-level concerns (task execution, distributed memory, mDNS
/// discovery, RDMA transport) are planned for later phases — see
/// ARCHITECTURE.md and docs/ROADMAP.md.
use anyhow::Context;
use clap::Parser;
use std::sync::Arc;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

mod exec;
mod gpu;
mod heartbeat;
mod limits;
mod node_service;
mod pool;
mod resources;
mod vram;

/// Generated protobuf + gRPC types from the shared .proto definitions.
#[allow(clippy::all)]
mod compute {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/compute.v1.rs"));
    }
}

/// CLI arguments for the node agent.
#[derive(Parser, Debug)]
#[command(name = "compute-agent", version)]
#[command(about = "Distributed compute fabric node agent", long_about = None)]
struct Args {
    /// Address of the control plane (host:port, e.g. "localhost:9000")
    #[arg(short, long, default_value = "http://localhost:9000")]
    control_plane: String,

    /// Node ID (auto-detected if not set)
    #[arg(short, long)]
    node_id: Option<String>,

    /// Log level (trace, debug, info, warn, error)
    #[arg(long, default_value = "info")]
    log_level: String,

    /// TLS certificate (PEM) for the NodeService listener; enables TLS for
    /// control-plane -> agent calls
    #[arg(long)]
    listen_tls_cert: Option<String>,

    /// Private key (PEM) for the NodeService listener
    #[arg(long)]
    listen_tls_key: Option<String>,

    /// CA bundle (PEM) for verifying control-plane client certificates
    /// (enables mTLS on the NodeService listener)
    #[arg(long)]
    listen_tls_client_ca: Option<String>,

    /// Override GPU detection (useful for testing without GPUs)
    #[arg(long)]
    mock_gpu_count: Option<usize>,

    /// Address this agent's NodeService listens on for control-plane RPCs
    #[arg(long, default_value = "0.0.0.0:9100")]
    listen_addr: String,

    /// Address advertised to the control plane (default: this host's LAN IP
    /// with the --listen-addr port)
    #[arg(long)]
    advertise_addr: Option<String>,

    /// Max RAM this node lends to the cluster (e.g. 4G, 512M; 0 = half of RAM)
    #[arg(long, default_value = "0")]
    pool_max_ram: String,

    /// Max VRAM this node lends to the cluster (e.g. 2G; 0 = all free VRAM)
    #[arg(long, default_value = "0")]
    pool_max_vram: String,

    /// Agent token for control plane authentication
    #[arg(long, default_value = "")]
    agent_token: String,

    /// Path to CA certificate (PEM) for verifying control plane TLS
    #[arg(long)]
    tls_ca_cert: Option<String>,

    /// Path to agent certificate (PEM) for mTLS client authentication
    #[arg(long)]
    tls_cert: Option<String>,

    /// Path to agent private key (PEM) for mTLS client authentication
    #[arg(long)]
    tls_key: Option<String>,

    /// Expected TLS server name (CN/SAN) for certificate validation
    #[arg(long, default_value = "control-plane")]
    tls_domain: String,

    /// cgroup v2 directory the agent owns for task CPU/RAM limits
    #[arg(long, default_value = "/sys/fs/cgroup/nmonit")]
    cgroup_root: String,

    /// Refuse to run tasks whose CPU/RAM limits cannot be enforced
    #[arg(long)]
    require_limits: bool,

    /// Max reconnection attempts before giving up (0 = unlimited)
    #[arg(long, default_value = "10")]
    max_reconnect_attempts: u32,

    /// Initial reconnection backoff (seconds)
    #[arg(long, default_value = "1")]
    reconnect_backoff_secs: u64,
}

/// Build the TLS client config from the CLI flags.
///
/// All three credential paths are required for mTLS.  A partial configuration
/// is rejected instead of silently falling back to plaintext, which would be a
/// dangerous surprise for an operator who supplied a certificate path.
fn build_tls_config(args: &Args) -> anyhow::Result<Option<heartbeat::TlsConfig>> {
    match (&args.tls_ca_cert, &args.tls_cert, &args.tls_key) {
        (Some(ca), Some(cert), Some(key)) => {
            if !args.control_plane.starts_with("https://") {
                anyhow::bail!("TLS credentials require an https:// control-plane URL");
            }
            Ok(Some(heartbeat::TlsConfig {
                ca_cert_path: ca.clone(),
                cert_path: cert.clone(),
                key_path: key.clone(),
                domain_name: Some(args.tls_domain.clone()),
            }))
        }
        (None, None, None) => {
            tracing::warn!("TLS not configured — connecting with plaintext (insecure)");
            Ok(None)
        }
        _ => anyhow::bail!("--tls-ca-cert, --tls-cert and --tls-key must be supplied together"),
    }
}

/// Parse a byte size such as `512M`, `4G`, or a plain byte count.
fn parse_size(input: &str) -> anyhow::Result<u64> {
    let s = input.trim();
    if s.is_empty() {
        anyhow::bail!("size must not be empty");
    }
    let (digits, multiplier) = match s.chars().last().unwrap().to_ascii_uppercase() {
        'K' => (&s[..s.len() - 1], 1024u64),
        'M' => (&s[..s.len() - 1], 1024 * 1024),
        'G' => (&s[..s.len() - 1], 1024 * 1024 * 1024),
        'T' => (&s[..s.len() - 1], 1024 * 1024 * 1024 * 1024),
        _ => (s, 1),
    };
    let value: u64 = digits
        .trim()
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid size {input:?}"))?;
    value
        .checked_mul(multiplier)
        .ok_or_else(|| anyhow::anyhow!("size {input:?} overflows u64"))
}

/// Best-effort LAN IP: the local address the kernel would use to reach the
/// control plane. Falls back to the hostname, then loopback.
fn resolve_local_ip(control_plane: &str) -> String {
    let host_port = control_plane
        .trim_start_matches("https://")
        .trim_start_matches("http://")
        .split('/')
        .next()
        .unwrap_or(control_plane);
    let host = match host_port.rsplit_once(':') {
        Some((h, _)) => h,
        None => host_port,
    };

    if let Ok(addrs) = std::net::ToSocketAddrs::to_socket_addrs(&(host, 9000)) {
        for addr in addrs {
            let bind = if addr.is_ipv4() {
                "0.0.0.0:0"
            } else {
                "[::]:0"
            };
            if let Ok(sock) = std::net::UdpSocket::bind(bind)
                && sock.connect(addr).is_ok()
                && let Ok(local) = sock.local_addr()
                && !local.ip().is_unspecified()
            {
                return local.ip().to_string();
            }
        }
    }

    hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .unwrap_or_else(|| "127.0.0.1".into())
}

/// Build the TLS configuration for the NodeService listener.
///
/// Supplying a client CA additionally requires the control plane to present a
/// certificate, i.e. mTLS in both directions.
fn build_node_tls(args: &Args) -> anyhow::Result<Option<tonic::transport::ServerTlsConfig>> {
    use tonic::transport::{Certificate, Identity, ServerTlsConfig};

    match (&args.listen_tls_cert, &args.listen_tls_key) {
        (None, None) => {
            if args.listen_tls_client_ca.is_some() {
                anyhow::bail!(
                    "--listen-tls-client-ca requires --listen-tls-cert and --listen-tls-key"
                );
            }
            Ok(None)
        }
        (Some(cert_path), Some(key_path)) => {
            let cert_pem = std::fs::read(cert_path)
                .with_context(|| format!("failed to read --listen-tls-cert {cert_path}"))?;
            let key_pem = std::fs::read(key_path)
                .with_context(|| format!("failed to read --listen-tls-key {key_path}"))?;

            let mut config = ServerTlsConfig::new().identity(Identity::from_pem(cert_pem, key_pem));

            if let Some(ca_path) = &args.listen_tls_client_ca {
                let ca_pem = std::fs::read(ca_path)
                    .with_context(|| format!("failed to read --listen-tls-client-ca {ca_path}"))?;
                config = config.client_ca_root(Certificate::from_pem(ca_pem));
                tracing::info!("NodeService mTLS enabled: client certificates required");
            } else {
                tracing::info!("NodeService TLS enabled (server authentication only)");
            }
            Ok(Some(config))
        }
        _ => anyhow::bail!("--listen-tls-cert and --listen-tls-key must be supplied together"),
    }
}

/// Bind the NodeService listener and return the address the control plane
/// should use to reach this node.
async fn start_node_service(
    args: &Args,
    node_id: &str,
    credentials: Arc<node_service::Credentials>,
    pool: Arc<pool::ResourcePool>,
    tasks: Arc<exec::TaskRunner>,
) -> anyhow::Result<String> {
    let listen: std::net::SocketAddr = args
        .listen_addr
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid --listen-addr {:?}: {e}", args.listen_addr))?;
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .map_err(|e| anyhow::anyhow!("failed to bind node service on {listen}: {e}"))?;
    let bound = listener.local_addr()?;

    let advertise = match &args.advertise_addr {
        Some(addr) => addr.clone(),
        None => format!("{}:{}", resolve_local_ip(&args.control_plane), bound.port()),
    };

    let service =
        node_service::NodeAgent::new(node_id.to_string(), credentials, pool, tasks).into_service();

    let mut builder = tonic::transport::Server::builder();
    if let Some(tls) = build_node_tls(args)? {
        builder = builder
            .tls_config(tls)
            .context("failed to configure NodeService TLS")?;
    }

    let addr = bound;
    tokio::spawn(async move {
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        if let Err(err) = builder
            .add_service(service)
            .serve_with_incoming(incoming)
            .await
        {
            tracing::error!(error = %err, addr = %addr, "node service stopped");
        }
    });

    tracing::info!(listen = %bound, advertised = %advertise, "node service listening");
    Ok(advertise)
}

/// Resolve when the process receives SIGINT or SIGTERM.
///
/// The future is created once and polled around connection attempts, backoff,
/// and live-stream handling, so systemd and container shutdowns are honored in
/// every state instead of only while a heartbeat stream is connected.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(signal) => signal,
                Err(err) => {
                    tracing::error!(error = %err, "failed to install SIGTERM handler");
                    if let Err(err) = tokio::signal::ctrl_c().await {
                        tracing::error!(error = %err, "failed to wait for Ctrl+C");
                    }
                    return;
                }
            };

        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                if let Err(err) = result {
                    tracing::error!(error = %err, "failed to wait for Ctrl+C");
                }
            }
            _ = sigterm.recv() => {}
        }
    }

    #[cfg(not(unix))]
    {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %err, "failed to wait for Ctrl+C");
        }
    }

    tracing::info!("shutdown signal received");
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // Initialize structured logging (JSON to stdout)
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&args.log_level)),
        )
        .json()
        .init();

    tracing::info!(
        node_id = ?args.node_id,
        control_plane = %args.control_plane,
        "compute-agent starting"
    );

    // --- Phase 1: Discover hardware resources (once) ---
    let resources = resources::discover_resources(&args).await?;
    let node_id = resources.node_id.clone();

    tracing::info!(
        node_id = %node_id,
        cpu_cores = resources.cpu.as_ref().map(|c| c.physical_cores).unwrap_or(0),
        ram_gb = resources
            .memory
            .as_ref()
            .map(|m| m.total_bytes / (1024 * 1024 * 1024))
            .unwrap_or(0),
        gpu_count = resources.gpus.len(),
        "hardware resources discovered"
    );

    // --- Main connection loop with reconnection ---
    let mut attempt: u32 = 0;
    let mut backoff = Duration::from_secs(args.reconnect_backoff_secs);
    let max_backoff = Duration::from_secs(60);

    let agent_token = if args.agent_token.is_empty() {
        None
    } else {
        Some(args.agent_token.clone())
    };

    let tls_config = build_tls_config(&args)?;

    // --- Resource pooling: lend this node's RAM, VRAM and CPU to the cluster ---
    let ram_limit = if args.pool_max_ram.trim() == "0" {
        resources
            .memory
            .as_ref()
            .map(|m| m.total_bytes / 2)
            .unwrap_or(0)
    } else {
        parse_size(&args.pool_max_ram)?
    };
    let vram_limit = if args.pool_max_vram.trim() == "0" {
        0
    } else {
        parse_size(&args.pool_max_vram)?
    };

    let pool = Arc::new(pool::ResourcePool::new(ram_limit, vram_limit));
    if args.require_limits && !limits::cgroup_v2_available() {
        anyhow::bail!("--require-limits needs cgroup v2, which is not mounted on this host");
    }
    if !limits::cgroup_v2_available() {
        tracing::warn!("cgroup v2 not mounted: task CPU/RAM limits will not be enforced");
    }
    let tasks = Arc::new(exec::TaskRunner::new(
        std::path::PathBuf::from(&args.cgroup_root),
        args.require_limits,
    ));
    // The control plane issues a per-node credential at registration; until then
    // the shared agent token is what NodeService callers must present.
    let credentials = Arc::new(node_service::Credentials::new(args.agent_token.clone()));

    if !vram::available() {
        tracing::info!("no CUDA driver on this node; it can lend RAM and CPU but not VRAM");
    }
    let node_address = start_node_service(
        &args,
        &node_id,
        credentials.clone(),
        pool.clone(),
        tasks.clone(),
    )
    .await?;

    tracing::info!(
        node_id = %node_id,
        ram_limit_bytes = ram_limit,
        vram_limit_bytes = vram_limit,
        address = %node_address,
        "resources pooled to cluster"
    );

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        attempt += 1;

        let connect_result = tokio::select! {
            _ = &mut shutdown => return Ok(()),
            result = heartbeat::HeartbeatManager::connect(
                args.control_plane.clone(),
                resources.clone(),
                agent_token.clone(),
                tls_config.clone(),
                node_address.clone(),
            ) => result,
        };

        match connect_result {
            Ok(mut conn) => {
                // Reset reconnection state on successful connection
                attempt = 0;
                backoff = Duration::from_secs(args.reconnect_backoff_secs);

                // Registration is where the control plane mints this node's
                // credential; install it (or clear it on rotation) before any
                // NodeService call can arrive.
                credentials.set_node_token(Some(conn.node_token.clone()));

                let heartbeat_interval_ms = conn.heartbeat_interval_ms;
                let heartbeat_dur = Duration::from_millis(heartbeat_interval_ms.max(1000));

                let mut heartbeat_tick = tokio::time::interval(heartbeat_dur);
                // Avoid a burst of catch-up heartbeats after a long stall.
                heartbeat_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut sequence: u64 = 0; // Start at 0 since connect() sends seq=0

                // The interval's first tick is immediate, and it is left in
                // place on purpose: the heartbeat sent from connect() carries
                // no utilization, so this one reports real capacity as soon as
                // the stream is open. Without it the control plane would see a
                // freshly (re-)registered node as having nothing free until the
                // next interval, and would refuse to place work on it.

                tracing::info!(
                    node_id = %node_id,
                    interval_ms = heartbeat_interval_ms,
                    "compute-agent initialized and running"
                );

                // Main event loop
                let stream_ended = loop {
                    tokio::select! {
                        // --- Send heartbeat periodically ---
                        _ = heartbeat_tick.tick() => {
                            sequence += 1;
                            let util = tokio::task::spawn_blocking(resources::collect_utilization)
                                .await
                                .unwrap_or_else(|e| {
                                    tracing::error!(error = %e, "spawn_blocking panicked in collect_utilization");
                                    crate::compute::v1::NodeUtilization::default()
                                });
                            // Bound the send so a wedged stream cannot block
                            // shutdown or instruction handling indefinitely.
                            // Report live task state so the control plane sees
                            // work running on this node without polling it.
                            let task_status = tasks.snapshot(&node_id).await;
                            match tokio::time::timeout(
                                heartbeat_dur,
                                conn.send_heartbeat(sequence, util, task_status),
                            )
                            .await
                            {
                                Ok(Ok(())) => tracing::debug!(sequence, "heartbeat sent"),
                                Ok(Err(e)) => {
                                    tracing::error!(error = %e, "failed to send heartbeat");
                                    break true; // stream ended, reconnect
                                }
                                Err(_) => {
                                    tracing::error!(
                                        sequence,
                                        timeout_ms = heartbeat_dur.as_millis() as u64,
                                        "heartbeat send timed out"
                                    );
                                    break true;
                                }
                            }
                        }

                        // --- Receive instructions from control plane ---
                        instruction = conn.next_instruction() => {
                            match instruction {
                                Some(heartbeat::ControlInstruction::PendingTasks(tasks)) => {
                                    tracing::info!(
                                        pending_count = tasks.len(),
                                        "received pending tasks from control plane"
                                    );
                                }
                                Some(heartbeat::ControlInstruction::CancelTasks(ids)) => {
                                    tracing::info!(
                                        cancel_count = ids.len(),
                                        cancel_ids = ?ids,
                                        "received task cancellations from control plane"
                                    );
                                }
                                None => {
                                    tracing::warn!("heartbeat stream ended, reconnecting");
                                    break true;
                                }
                            }
                        }

                        // --- Shutdown signal ---
                        _ = &mut shutdown => return Ok(()),
                    }
                };

                if stream_ended {
                    // conn is dropped here, aborting the background task
                    drop(conn);
                }
            }
            Err(e) => {
                tracing::error!(error = %e, attempt, "connection to control plane failed");
            }
        }

        // Check max attempts
        if args.max_reconnect_attempts > 0 && attempt >= args.max_reconnect_attempts {
            tracing::error!(
                attempts = attempt,
                "max reconnection attempts reached, exiting"
            );
            anyhow::bail!(
                "max reconnection attempts ({}) reached",
                args.max_reconnect_attempts
            );
        }

        tracing::info!(
            backoff_secs = backoff.as_secs(),
            attempt,
            "reconnecting to control plane"
        );
        tokio::select! {
            _ = &mut shutdown => return Ok(()),
            _ = tokio::time::sleep(backoff) => {}
        }

        // Exponential backoff with cap
        backoff = (backoff * 2).min(max_backoff);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args_with(extra: &[&str]) -> Args {
        let mut argv = vec!["compute-agent"];
        argv.extend_from_slice(extra);
        Args::try_parse_from(argv).expect("test arguments should parse")
    }

    #[test]
    fn test_tls_config_none_when_all_paths_absent() {
        assert!(build_tls_config(&args_with(&[])).unwrap().is_none());
    }

    #[test]
    fn test_tls_config_rejects_partial_paths() {
        let args = args_with(&["--tls-ca-cert", "ca.pem"]);
        assert!(build_tls_config(&args).is_err());
    }

    #[test]
    fn test_tls_config_accepts_complete_mtls_paths() {
        let args = args_with(&[
            "--control-plane",
            "https://localhost:9000",
            "--tls-ca-cert",
            "ca.pem",
            "--tls-cert",
            "agent.pem",
            "--tls-key",
            "agent.key",
        ]);
        let cfg = build_tls_config(&args)
            .unwrap()
            .expect("expected TLS config");
        assert_eq!(cfg.ca_cert_path, "ca.pem");
        assert_eq!(cfg.cert_path, "agent.pem");
        assert_eq!(cfg.key_path, "agent.key");
    }

    #[test]
    fn test_tls_config_requires_https_url() {
        let args = args_with(&[
            "--tls-ca-cert",
            "ca.pem",
            "--tls-cert",
            "agent.pem",
            "--tls-key",
            "agent.key",
        ]);
        assert!(build_tls_config(&args).is_err());
    }
}
