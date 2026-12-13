//! NodeService: the control-plane-facing API of a node agent.
//!
//! This is the reverse of `heartbeat.rs`. Instead of pushing state up to the
//! control plane, the agent listens here so the control plane can come down and
//! *use* the machine: run commands on its CPU, reserve its RAM, reserve its
//! VRAM, and move bytes into and out of those allocations.
//!
//! Every handler does real work. There are no acknowledgement-only stubs.

use crate::compute::v1::node_service_server::{NodeService, NodeServiceServer};
// Prost renames ALL_CAPS proto messages to UpperCamel (GPUHandle -> GpuHandle),
// so the generated names are used here.
use crate::compute::v1::{
    CancelTaskRequest, FreeGpuMemoryRequest, FreeGpuMemoryResponse, FreeMemoryRequest,
    FreeMemoryResponse, GpuHandle, GpuMemoryAllocRequest, GpuMemoryAllocResponse,
    MemoryAllocRequest, MemoryAllocResponse, MemoryHandle, ReadMemoryRequest, ReadMemoryResponse,
    TaskAck, TaskOutputRequest, TaskOutputResponse, TaskSpec, TaskStatus, TaskStatusRequest,
    WriteMemoryRequest, WriteMemoryResponse,
};
use crate::{exec, pool};
use std::sync::{Arc, RwLock};
use tonic::{Request, Response, Status};

/// Per-node credential issued by the control plane at registration.
///
/// The agent only answers NodeService calls that present the token it was
/// issued, so another machine that can reach this port still cannot run work or
/// reserve memory here. Re-registration rotates the token, which invalidates
/// the previous one.
///
/// Until the first registration completes — and when talking to a control
/// plane old enough not to issue per-node credentials — the shared
/// `--agent-token` is accepted instead, so rolling upgrades keep working.
#[derive(Default)]
pub struct Credentials {
    node_token: RwLock<Option<String>>,
    fallback: String,
}

impl Credentials {
    pub fn new(fallback: String) -> Self {
        Self {
            node_token: RwLock::new(None),
            fallback,
        }
    }

    /// Install the credential issued at registration. An empty token means the
    /// control plane issues none, so the shared fallback stays in force.
    pub fn set_node_token(&self, token: Option<String>) {
        let token = token.filter(|t| !t.is_empty());
        match token {
            Some(_) => tracing::debug!("per-node credential installed"),
            None => tracing::debug!("no per-node credential; using the shared agent token"),
        }
        *self.node_token.write().unwrap_or_else(|e| e.into_inner()) = token;
    }

    /// The token callers must present, if any authentication is configured.
    fn expected(&self) -> Option<String> {
        if let Some(token) = self
            .node_token
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            return Some(token);
        }
        if self.fallback.is_empty() {
            None
        } else {
            Some(self.fallback.clone())
        }
    }

    fn check<T>(&self, request: &Request<T>) -> Result<(), Status> {
        check_auth(request, self.expected().as_deref())
    }
}

/// Shared agent state behind the NodeService.
pub struct NodeAgent {
    node_id: String,
    credentials: Arc<Credentials>,
    pool: Arc<pool::ResourcePool>,
    tasks: Arc<exec::TaskRunner>,
}

impl NodeAgent {
    pub fn new(
        node_id: String,
        credentials: Arc<Credentials>,
        pool: Arc<pool::ResourcePool>,
        tasks: Arc<exec::TaskRunner>,
    ) -> Self {
        Self {
            node_id,
            credentials,
            pool,
            tasks,
        }
    }

    /// Wrap this agent in a tonic server ready to be added to a transport.
    pub fn into_service(self) -> NodeServiceServer<Self> {
        NodeServiceServer::new(self)
    }
}

/// Reject calls that do not carry the expected token. `None` disables auth.
fn check_auth<T>(req: &Request<T>, token: Option<&str>) -> Result<(), Status> {
    let token = match token {
        Some(t) if !t.is_empty() => t,
        _ => return Ok(()),
    };
    let expected = format!("Bearer {token}");
    match req
        .metadata()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
    {
        Some(value) if value == expected => Ok(()),
        Some(_) => Err(Status::permission_denied("invalid node credential")),
        None => Err(Status::unauthenticated("missing authorization token")),
    }
}

#[tonic::async_trait]
impl NodeService for NodeAgent {
    async fn execute_task(&self, request: Request<TaskSpec>) -> Result<Response<TaskAck>, Status> {
        self.credentials.check(&request)?;
        let spec = request.into_inner();
        self.tasks
            .start(&spec)
            .await
            .map(|()| {
                Response::new(TaskAck {
                    accepted: true,
                    error: String::new(),
                })
            })
            .map_err(Status::failed_precondition)
    }

    async fn get_task_status(
        &self,
        request: Request<TaskStatusRequest>,
    ) -> Result<Response<TaskStatus>, Status> {
        self.credentials.check(&request)?;
        let task_id = request.into_inner().task_id;
        self.tasks
            .status(&task_id, &self.node_id)
            .await
            .map(Response::new)
            .map_err(Status::not_found)
    }

    async fn task_output(
        &self,
        request: Request<TaskOutputRequest>,
    ) -> Result<Response<TaskOutputResponse>, Status> {
        self.credentials.check(&request)?;
        let req = request.into_inner();
        match self
            .tasks
            .output(&req.task_id, req.max_bytes as usize)
            .await
        {
            Ok((stdout, stderr, truncated)) => Ok(Response::new(TaskOutputResponse {
                success: true,
                stdout,
                stderr,
                truncated,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(TaskOutputResponse {
                success: false,
                error: e,
                ..Default::default()
            })),
        }
    }

    async fn cancel_task(
        &self,
        request: Request<CancelTaskRequest>,
    ) -> Result<Response<TaskAck>, Status> {
        self.credentials.check(&request)?;
        let task_id = request.into_inner().task_id;
        match self.tasks.cancel(&task_id).await {
            Ok(()) => Ok(Response::new(TaskAck {
                accepted: true,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(TaskAck {
                accepted: false,
                error: e,
            })),
        }
    }

    async fn allocate_memory(
        &self,
        request: Request<MemoryAllocRequest>,
    ) -> Result<Response<MemoryAllocResponse>, Status> {
        self.credentials.check(&request)?;
        let req = request.into_inner();
        match self.pool.allocate_ram(&req.allocation_id, req.size_bytes) {
            Ok(size) => {
                let (ram, vram) = self.pool.reserved();
                tracing::info!(
                    lent_ram_bytes = ram,
                    lent_vram_bytes = vram,
                    "RAM allocation accepted"
                );
                Ok(Response::new(MemoryAllocResponse {
                    success: true,
                    handle: Some(MemoryHandle {
                        allocation_id: req.allocation_id,
                        node_id: self.node_id.clone(),
                        remote_key: 0,
                        address: 0,
                        size_bytes: size,
                    }),
                    error: String::new(),
                }))
            }
            Err(e) => Ok(Response::new(MemoryAllocResponse {
                success: false,
                handle: None,
                error: e,
            })),
        }
    }

    async fn allocate_gpu_memory(
        &self,
        request: Request<GpuMemoryAllocRequest>,
    ) -> Result<Response<GpuMemoryAllocResponse>, Status> {
        self.credentials.check(&request)?;
        let req = request.into_inner();
        match self
            .pool
            .allocate_vram(&req.allocation_id, req.size_bytes, req.gpu_device_index)
        {
            Ok((device, address)) => Ok(Response::new(GpuMemoryAllocResponse {
                success: true,
                handle: Some(GpuHandle {
                    allocation_id: req.allocation_id,
                    node_id: self.node_id.clone(),
                    gpu_device_index: device,
                    gpu_address: address,
                    size_bytes: req.size_bytes,
                    gpu_remote_key: 0,
                }),
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(GpuMemoryAllocResponse {
                success: false,
                handle: None,
                error: e,
            })),
        }
    }

    async fn write_memory(
        &self,
        request: Request<WriteMemoryRequest>,
    ) -> Result<Response<WriteMemoryResponse>, Status> {
        self.credentials.check(&request)?;
        let req = request.into_inner();
        match self.pool.write(&req.allocation_id, req.offset, &req.data) {
            Ok(written) => Ok(Response::new(WriteMemoryResponse {
                success: true,
                bytes_written: written,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(WriteMemoryResponse {
                success: false,
                bytes_written: 0,
                error: e,
            })),
        }
    }

    async fn read_memory(
        &self,
        request: Request<ReadMemoryRequest>,
    ) -> Result<Response<ReadMemoryResponse>, Status> {
        self.credentials.check(&request)?;
        let req = request.into_inner();
        match self.pool.read(&req.allocation_id, req.offset, req.length) {
            Ok(data) => Ok(Response::new(ReadMemoryResponse {
                success: true,
                data,
                error: String::new(),
            })),
            Err(e) => Ok(Response::new(ReadMemoryResponse {
                success: false,
                data: Vec::new(),
                error: e,
            })),
        }
    }

    async fn free_memory(
        &self,
        request: Request<FreeMemoryRequest>,
    ) -> Result<Response<FreeMemoryResponse>, Status> {
        self.credentials.check(&request)?;
        let allocation_id = request.into_inner().allocation_id;
        Ok(Response::new(FreeMemoryResponse {
            success: self.pool.free(&allocation_id),
        }))
    }

    async fn free_gpu_memory(
        &self,
        request: Request<FreeGpuMemoryRequest>,
    ) -> Result<Response<FreeGpuMemoryResponse>, Status> {
        self.credentials.check(&request)?;
        let allocation_id = request.into_inner().allocation_id;
        Ok(Response::new(FreeGpuMemoryResponse {
            success: self.pool.free(&allocation_id),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::metadata::MetadataValue;

    fn agent(token: &str) -> NodeAgent {
        NodeAgent::new(
            "node-test".into(),
            Arc::new(Credentials::new(token.into())),
            Arc::new(pool::ResourcePool::new(16 * 1024 * 1024, 0)),
            Arc::new(exec::TaskRunner::default()),
        )
    }

    fn req<T>(payload: T) -> Request<T> {
        Request::new(payload)
    }

    #[test]
    fn test_auth_allows_when_no_token_configured() {
        assert!(check_auth(&req(()), None).is_ok());
        assert!(check_auth(&req(()), Some("")).is_ok());
    }

    #[test]
    fn test_auth_rejects_missing_and_wrong_token() {
        assert!(check_auth(&req(()), Some("secret")).is_err());

        let mut r = req(());
        r.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from("Bearer wrong").unwrap(),
        );
        assert!(check_auth(&r, Some("secret")).is_err());

        let mut ok = req(());
        ok.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from("Bearer secret").unwrap(),
        );
        assert!(check_auth(&ok, Some("secret")).is_ok());
    }

    #[test]
    fn test_credentials_prefer_the_node_token_and_rotate() {
        // Before the control plane issues a credential, the shared token works.
        fn with_token(token: &str) -> Request<()> {
            let mut r = Request::new(());
            r.metadata_mut().insert(
                "authorization",
                MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
            );
            r
        }

        let creds = Credentials::new("shared".into());
        assert!(creds.check(&with_token("shared")).is_ok());

        // Once issued, only the per-node credential is accepted.
        creds.set_node_token(Some("node-a".into()));
        assert!(creds.check(&with_token("node-a")).is_ok());
        assert!(creds.check(&with_token("shared")).is_err());

        // Re-registration rotates it: the previous credential stops working.
        creds.set_node_token(Some("node-b".into()));
        assert!(creds.check(&with_token("node-b")).is_ok());
        assert!(creds.check(&with_token("node-a")).is_err());

        // An empty token (old control plane) falls back to the shared one.
        creds.set_node_token(None);
        assert!(creds.check(&with_token("shared")).is_ok());
    }

    #[test]
    fn test_credentials_open_only_when_nothing_is_configured() {
        let open = Credentials::new(String::new());
        assert!(open.check(&Request::new(())).is_ok());
    }

    #[tokio::test]
    async fn test_allocate_memory_returns_real_handle() {
        // A node with a credential rejects unauthenticated callers outright.
        let secured = agent("node-secret");
        assert!(
            secured
                .allocate_memory(req(MemoryAllocRequest {
                    allocation_id: "unauthorized".into(),
                    size_bytes: 4096,
                    ..Default::default()
                }))
                .await
                .is_err(),
            "unauthenticated callers must be rejected when a credential is set"
        );

        let a = agent("");
        let resp = a
            .allocate_memory(req(MemoryAllocRequest {
                allocation_id: "alloc-1".into(),
                size_bytes: 4096,
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(resp.success, "{:?}", resp.error);
        let handle = resp.handle.unwrap();
        assert_eq!(handle.node_id, "node-test");
        assert_eq!(handle.size_bytes, 4096);
    }

    #[tokio::test]
    async fn test_write_then_read_across_rpc() {
        let a = agent("");
        a.allocate_memory(req(MemoryAllocRequest {
            allocation_id: "alloc-2".into(),
            size_bytes: 4096,
            ..Default::default()
        }))
        .await
        .unwrap();

        let written = a
            .write_memory(req(WriteMemoryRequest {
                allocation_id: "alloc-2".into(),
                offset: 128,
                data: b"shared across machines".to_vec(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(written.success, "{}", written.error);
        assert_eq!(written.bytes_written, 22);

        let read = a
            .read_memory(req(ReadMemoryRequest {
                allocation_id: "alloc-2".into(),
                offset: 128,
                length: 22,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(read.success, "{}", read.error);
        assert_eq!(read.data, b"shared across machines");
    }

    #[tokio::test]
    async fn test_memory_errors_are_reported_not_swallowed() {
        let a = agent("");
        let resp = a
            .allocate_memory(req(MemoryAllocRequest {
                allocation_id: "too-big".into(),
                size_bytes: 64 * 1024 * 1024,
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!resp.success);
        assert!(!resp.error.is_empty());

        let read = a
            .read_memory(req(ReadMemoryRequest {
                allocation_id: "missing".into(),
                offset: 0,
                length: 1,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!read.success);
    }

    #[tokio::test]
    async fn test_free_memory() {
        let a = agent("");
        a.allocate_memory(req(MemoryAllocRequest {
            allocation_id: "alloc-3".into(),
            size_bytes: 4096,
            ..Default::default()
        }))
        .await
        .unwrap();
        let freed = a
            .free_memory(req(FreeMemoryRequest {
                allocation_id: "alloc-3".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(freed.success);
    }
}
