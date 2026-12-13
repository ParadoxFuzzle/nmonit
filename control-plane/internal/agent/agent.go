// Package agent implements the gRPC AgentService server side of the control plane.
//
// AgentServer accepts Register/Heartbeat from compute nodes and writes their
// state into an injected *registry.NodeRegistry. Its task and memory RPCs are
// cluster-facing entry points: they are scheduled onto a node and executed
// there through that node's NodeService by the injected *pool.Pool. They are
// not acknowledgements — an accepted task is running somewhere in the cluster.
//
// Auth and per-field validation are factored out into small helpers
// (checkAuth, AuthUnaryInterceptorFor, validateBearerToken, validateAll) so
// the RPC handlers stay focused on what to do once input has been validated.
// Streaming RPCs call checkAuth inline because gRPC stream interceptors wrap
// the stream object, not the open call.
package agent

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"io"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	computev1 "github.com/ParadoxFuzzle/control-plane/gen/compute/v1"
	"github.com/ParadoxFuzzle/control-plane/internal/pool"
	"github.com/ParadoxFuzzle/control-plane/internal/registry"
	"github.com/ParadoxFuzzle/control-plane/internal/validator"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// AgentServer implements the AgentService gRPC server.
type AgentServer struct {
	computev1.UnimplementedAgentServiceServer
	registry   *registry.NodeRegistry
	pool       *pool.Pool
	clusterID  string
	leaderAddr string

	// Shared secret for agent authentication (empty = no auth).
	agentToken string

	// nodeTokenTTL is how long a per-node credential stays valid. Zero (the
	// default) means credentials do not expire.
	nodeTokenTTL time.Duration
}

// NewAgentServer constructs an AgentServer wired to the given registry and
// resource pool. Passing a nil pool disables the execution and allocation RPCs.
func NewAgentServer(reg *registry.NodeRegistry, p *pool.Pool, clusterID, leaderAddr, agentToken string) *AgentServer {
	return &AgentServer{
		registry:   reg,
		pool:       p,
		clusterID:  clusterID,
		leaderAddr: leaderAddr,
		agentToken: agentToken,
	}
}

// SetNodeTokenTTL sets how long per-node credentials stay valid. Zero, the
// default, keeps them valid until the node re-registers. An expired credential
// is not presented to the node: the node is asked to re-register, which issues
// a fresh one without restarting the agent.
func (s *AgentServer) SetNodeTokenTTL(ttl time.Duration) {
	s.nodeTokenTTL = ttl
}

// poolError maps pool errors onto gRPC status codes so clients can react to a
// capacity shortfall instead of a generic internal error.
func poolError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, pool.ErrNoCapacity):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, pool.ErrUnknownAllocation), errors.Is(err, pool.ErrUnknownTask):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, pool.ErrNodeNotFound):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, pool.ErrCredentialRevoked), errors.Is(err, pool.ErrCredentialExpired):
		// The node has to re-register before its resources can be pooled again.
		return status.Error(codes.Unauthenticated, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

// poolUnavailable is the shared error for RPCs that need a live resource pool.
func (s *AgentServer) poolUnavailable() error {
	if s.pool == nil {
		return status.Error(codes.FailedPrecondition, "resource pool is not configured on this control plane")
	}
	return nil
}

// checkAuth applies AgentServer's bearer-token policy to a unary context.
// Streaming RPCs call this inline (see Heartbeat).
func (s *AgentServer) checkAuth(ctx context.Context) error {
	return validateBearerToken(ctx, s.agentToken)
}

// AuthUnaryInterceptorFor returns a gRPC unary interceptor that applies
// AgentServer's bearer-token policy to every unary RPC before dispatch.
// Use this from cmd/control-plane/main.go via grpc.ChainUnaryInterceptor.
func AuthUnaryInterceptorFor(agentToken string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := validateBearerToken(ctx, agentToken); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// validateBearerToken is the shared core of checkAuth / AuthUnaryInterceptorFor.
// Returns nil if expectedToken is empty (no auth configured) or if the
// supplied "authorization" metadata token matches; otherwise a gRPC status
// error so callers can `return nil, err`.
func validateBearerToken(ctx context.Context, expectedToken string) error {
	if expectedToken == "" {
		return nil
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing metadata")
	}
	tokens := md.Get("authorization")
	if len(tokens) == 0 {
		return status.Error(codes.Unauthenticated, "missing authorization token")
	}
	expected := "Bearer " + expectedToken
	for _, tok := range tokens {
		if subtle.ConstantTimeCompare([]byte(tok), []byte(expected)) == 1 {
			return nil
		}
	}
	return status.Error(codes.PermissionDenied, "invalid token")
}

// logValidationRejection emits a WARN-level audit entry on validation failure.
// It pulls the peer address from the gRPC context so rejected attempts are
// traceable. Beyond the field name and a free-form detail, the audit line
// carries a structured source-location record so an operator can jump
// straight to the failing rule:
//   - chain_pos    : zero-based index of the failing check inside its parent chain.
//   - source_file  : repo-relative path of the call site that declared the check.
//   - source_line  : 1-based line number within source_file.
func logValidationRejection(ctx context.Context, method, field, detail, sourceFile string, sourceLine int, position int) {
	remoteIP := "unknown"
	if p, ok := peer.FromContext(ctx); ok {
		remoteIP = p.Addr.String()
	}
	log.Warn().
		Str("remote_ip", remoteIP).
		Str("method", method).
		Str("field", field).
		// chain_pos: zero-based chain index of the failing check.
		Int("chain_pos", position).
		// Structured source-location: lets operators jump from the audit
		// line straight to the file:line that declared the check.
		Str("source_file", sourceFile).
		Int("source_line", sourceLine).
		Str("detail", detail).
		Msg("validation rejected")
}

// validationCheck describes one input-validation rule for a gRPC method.
// `field` is used for the audit-log entry on failure. `sourceFile` and
// `sourceLine` are auto-populated by newCheck at construction time so the
// audit log records exactly where in the codebase each rule was declared.
type validationCheck struct {
	field      string
	sourceFile string
	sourceLine int
	check      func() error
}

// newCheck constructs a validationCheck and records the file:line of its
// call site so audit-log failures can be traced to a precise code location.
//
// The runtime.Caller depth is 1 inside this helper. From newCheck's
// perspective the stack at the moment runtime.Caller runs is:
//   - skip 0: the line in this function where runtime.Caller is invoked.
//   - skip 1: the caller of newCheck — i.e. the AgentServer handler (or test)
//     that wrote `newCheck(...)`. That's the location we want on the audit log.
//
// (Skip is intentionally 1, not 2: Go's testing framework and gRPC infrastructure
// add extra frames above production callers, so a fixed larger skip would land
// on the test runner or gRPC server, not the call site we care about. Skip=1
// always points to the immediate caller of newCheck regardless of context.)
func newCheck(field string, check func() error) validationCheck {
	_, file, line, ok := runtime.Caller(1)
	if !ok {
		file = "unknown"
		line = 0
	} else {
		file = trimToRepoPath(file)
	}
	return validationCheck{
		field:      field,
		sourceFile: file,
		sourceLine: line,
		check:      check,
	}
}

// trimToRepoPath converts an absolute file path to a repo-relative one so
// audit logs are IDE-navigable rather than host-machinery-dependent.
//
// Heuristic, in priority order:
//  1. The first "/internal/" segment (this project keeps all production Go
//     code under internal/). Trim to "internal/..." — the module-name prefix
//     is dropped on purpose; if a future maintainer wants module disambiguation
//     they can wire module markers as the FIRST preference instead.
//  2. First occurrence of "/control-plane/" or "/cli/" — keeps the module
//     name in the path so cross-module audit consumers can tell them apart.
//  3. filepath.Base as a last-ditch fallback for unrelated paths.
//
// Note: First-occurrence (`strings.Index`) is used in priority 2 because the
// module root appears exactly once at the start of the path; a project path
// like `/repo/control-plane/cmd/control-plane/main.go` contains the substring
// twice, and only the FIRST is the project's module root.
func trimToRepoPath(abs string) string {
	if i := strings.Index(abs, "/internal/"); i >= 0 {
		return abs[i+1:] // drop leading "/"; keep "internal/..."
	}
	for _, marker := range []string{"control-plane/", "cli/"} {
		if i := strings.Index(abs, "/"+marker); i >= 0 {
			return abs[i+1:]
		}
	}
	return filepath.Base(abs)
}

// validateAll runs each check in order and returns the first failure.
// On failure it emits the audit log via logValidationRejection (carrying
// the failing check's zero-based chain index and the auto-captured
// source_file/source_line) and returns the gRPC status error so callers can
// simply `return nil, err`.
func validateAll(ctx context.Context, method string, checks []validationCheck) error {
	for i, c := range checks {
		if err := c.check(); err != nil {
			logValidationRejection(ctx, method, c.field, err.Error(), c.sourceFile, c.sourceLine, i)
			return err
		}
	}
	return nil
}

// ============================================================================
// RPC handlers
// ============================================================================

func (s *AgentServer) Register(ctx context.Context, req *computev1.RegisterRequest) (*computev1.RegisterResponse, error) {
	if err := validateAll(ctx, "Register", []validationCheck{
		newCheck("node_id", func() error { return validator.ValidateNodeID(req.NodeId) }),
		newCheck("address", func() error { return validator.ValidateAddress(req.Address) }),
		newCheck("resources", func() error {
			if req.Resources == nil {
				return status.Error(codes.InvalidArgument, "resources must not be nil")
			}
			return nil
		}),
		newCheck("agent_version", func() error { return validator.ValidateVersion(req.AgentVersion) }),
	}); err != nil {
		return nil, err
	}

	log.Info().
		Str("node_id", req.NodeId).
		Str("address", req.Address).
		Str("version", req.AgentVersion).
		Msg("node registering")

	if req.Address == "" {
		// Without an address the control plane cannot reach this node to pool
		// its CPU/RAM/VRAM, so the node is monitor-only.
		log.Warn().
			Str("node_id", req.NodeId).
			Msg("node registered without a node-service address; its resources cannot be pooled")
	}

	// Mint the credential this node will present when the control plane uses
	// its CPU/RAM/VRAM, and give it the configured lifetime. Re-registration
	// rotates it, which is also how a revoked or expired credential is renewed.
	nodeToken, err := newNodeToken()
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to issue a node credential")
	}
	cred := registry.NodeCredential{Token: nodeToken}
	if s.nodeTokenTTL > 0 {
		cred.ExpiresAt = time.Now().Add(s.nodeTokenTTL)
	}
	log.Debug().
		Str("node_id", req.NodeId).
		Int64("ttl_seconds", int64(s.nodeTokenTTL/time.Second)).
		Msg("node credential issued")

	s.registry.RegisterWithCredential(req.NodeId, req.Address, req.Resources, cred)

	return &computev1.RegisterResponse{
		Accepted:            true,
		ClusterId:           s.clusterID,
		ControlPlaneLeader:  s.leaderAddr,
		HeartbeatIntervalMs: 5000,
		NodeToken:           nodeToken,
		NodeTokenTtlSeconds: int64(s.nodeTokenTTL / time.Second),
	}, nil
}

// newNodeToken mints a per-node credential. 256 bits of CSPRNG output is enough
// that a leaked token cannot be guessed, and it is scoped to a single node.
func newNodeToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

// rejectUnusableCredential ends a heartbeat stream whose node credential has
// been revoked or has expired.
//
// Ending the stream is what renews a credential without restarting the agent:
// the agent reconnects, and reconnecting calls Register again, which mints and
// installs a fresh credential in place. The stream is detached from the node
// first (bumping its connection ID) so the handler's deferred cleanup does not
// unregister a node that is about to come back.
func (s *AgentServer) rejectUnusableCredential(nodeID string) error {
	cred, ok := s.registry.Credential(nodeID)
	if !ok {
		return nil
	}
	switch {
	case cred.Revoked:
		s.registry.StaleStream(nodeID)
		return status.Errorf(codes.Unauthenticated,
			"node %q credential was revoked; re-register to receive a new one", nodeID)
	case cred.Expired(time.Now()):
		s.registry.StaleStream(nodeID)
		return status.Errorf(codes.Unauthenticated,
			"node %q credential expired; re-register to receive a new one", nodeID)
	default:
		return nil
	}
}

func (s *AgentServer) Heartbeat(stream computev1.AgentService_HeartbeatServer) error {
	// Auth check — reject unauthenticated streams before processing.
	// Stream RPCs can't use the unary interceptor (it wraps a single call,
	// not an open-ended stream), so checkAuth is called inline here.
	if err := s.checkAuth(stream.Context()); err != nil {
		return err
	}

	first, err := stream.Recv()
	if err != nil {
		if err == io.EOF {
			return nil
		}
		return err
	}
	nodeID := first.NodeId

	if err := validateAll(stream.Context(), "Heartbeat", []validationCheck{
		newCheck("node_id", func() error { return validator.ValidateNodeID(nodeID) }),
		newCheck("tasks", func() error { return validator.ValidateHeartbeatTaskCount(len(first.Tasks)) }),
	}); err != nil {
		return err
	}

	connID := s.registry.ConnectionID(nodeID)
	if connID == 0 {
		log.Warn().Str("node_id", nodeID).Msg("heartbeat stream rejected: node not registered")
		return status.Errorf(codes.FailedPrecondition, "node %q is not registered; register before opening a heartbeat stream", nodeID)
	}

	// Every return path closes this stream. Remove the node unless it has
	// already re-registered under a newer connection ID.
	defer s.registry.RemoveIfConnectionMatches(nodeID, connID)

	log.Info().Str("node_id", nodeID).Uint64("conn_id", connID).Msg("heartbeat stream opened")

	if !s.registry.UpdateHeartbeat(nodeID, connID, first.Utilization, first.Tasks) {
		return status.Errorf(codes.NotFound, "node %q was removed while opening heartbeat stream", nodeID)
	}
	if err := s.rejectUnusableCredential(nodeID); err != nil {
		return err
	}

	done := make(chan struct{})
	defer close(done)

	if err := stream.Send(&computev1.HeartbeatResponse{
		Acknowledged: true,
		Sequence:     first.Sequence,
	}); err != nil {
		log.Warn().Err(err).Msg("failed to send initial heartbeat ack")
		return err
	}

	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if err := stream.Send(&computev1.HeartbeatResponse{
					Acknowledged: true,
				}); err != nil {
					log.Warn().Err(err).Msg("failed to send heartbeat ack")
					return
				}
			}
		}
	}()

	for {
		req, err := stream.Recv()
		if err == io.EOF {
			log.Info().Str("node_id", nodeID).Msg("heartbeat stream closed")
			return nil
		}
		if err != nil {
			log.Warn().Err(err).Str("node_id", nodeID).Msg("heartbeat stream error")
			return err
		}

		if err := validateAll(stream.Context(), "Heartbeat", []validationCheck{
			newCheck("node_id", func() error {
				if req.NodeId != nodeID {
					return status.Errorf(codes.InvalidArgument, "node_id %q does not match stream node %q", req.NodeId, nodeID)
				}
				return validator.ValidateNodeID(req.NodeId)
			}),
			newCheck("tasks", func() error { return validator.ValidateHeartbeatTaskCount(len(req.Tasks)) }),
		}); err != nil {
			return err
		}

		if !s.registry.UpdateHeartbeat(nodeID, connID, req.Utilization, req.Tasks) {
			return status.Errorf(codes.NotFound, "node %q is no longer registered; re-register before continuing", nodeID)
		}
		if err := s.rejectUnusableCredential(nodeID); err != nil {
			return err
		}

		log.Debug().
			Str("node_id", req.NodeId).
			Uint64("sequence", req.Sequence).
			Msg("heartbeat received")
	}
}

func (s *AgentServer) ExecuteTask(ctx context.Context, req *computev1.TaskSpec) (*computev1.TaskAck, error) {
	if err := validateAll(ctx, "ExecuteTask", []validationCheck{
		newCheck("job_id", func() error { return validator.ValidateJobID(req.JobId) }),
		newCheck("container_image", func() error { return validator.ValidateContainerImage(req.ContainerImage) }),
		newCheck("command", func() error { return validator.ValidateCommands(req.Command) }),
		newCheck("env", func() error { return validator.ValidateEnvVars(req.Env) }),
		newCheck("priority", func() error { return validator.ValidatePriority(req.Priority) }),
	}); err != nil {
		return nil, err
	}
	if err := s.poolUnavailable(); err != nil {
		return nil, err
	}

	spec := pool.TaskSpec{
		Command:  req.Command,
		Env:      req.Env,
		JobID:    req.JobId,
		Priority: req.Priority,
	}
	if r := req.GetRequirements(); r != nil {
		spec.CPUs = float64(r.GetCpuCores())
		spec.MemoryBytes = r.GetMemoryBytes()
		if gpus := r.GetGpus(); len(gpus) > 0 {
			spec.VRAMBytes = gpus[0].GetVramBytes()
			if count := gpus[0].GetCount(); count > 1 {
				spec.VRAMBytes *= uint64(count)
			}
		}
	}

	rec, err := s.pool.SubmitTask(ctx, spec)
	if err != nil {
		log.Warn().Err(err).Strs("command", req.Command).Msg("task scheduling failed")
		return nil, poolError(err)
	}

	log.Info().
		Str("task_id", rec.ID).
		Str("node_id", rec.NodeID).
		Strs("command", rec.Command).
		Msg("task dispatched to node")

	return &computev1.TaskAck{Accepted: true}, nil
}

func (s *AgentServer) GetTaskStatus(ctx context.Context, req *computev1.TaskStatusRequest) (*computev1.TaskStatus, error) {
	if err := validateAll(ctx, "GetTaskStatus", []validationCheck{
		newCheck("task_id", func() error { return validator.ValidateTaskID(req.TaskId) }),
	}); err != nil {
		return nil, err
	}
	if err := s.poolUnavailable(); err != nil {
		return nil, err
	}
	st, err := s.pool.TaskStatus(ctx, req.TaskId)
	if err != nil {
		return nil, poolError(err)
	}
	return st, nil
}

func (s *AgentServer) TaskOutput(ctx context.Context, req *computev1.TaskOutputRequest) (*computev1.TaskOutputResponse, error) {
	if err := validateAll(ctx, "TaskOutput", []validationCheck{
		newCheck("task_id", func() error { return validator.ValidateTaskID(req.TaskId) }),
	}); err != nil {
		return nil, err
	}
	if err := s.poolUnavailable(); err != nil {
		return nil, err
	}
	out, err := s.pool.TaskOutput(ctx, req.TaskId, req.MaxBytes)
	if err != nil {
		return nil, poolError(err)
	}
	return out, nil
}

func (s *AgentServer) CancelTask(ctx context.Context, req *computev1.CancelTaskRequest) (*computev1.TaskAck, error) {
	if err := validateAll(ctx, "CancelTask", []validationCheck{
		newCheck("task_id", func() error { return validator.ValidateTaskID(req.TaskId) }),
	}); err != nil {
		return nil, err
	}
	if err := s.poolUnavailable(); err != nil {
		return nil, err
	}
	if err := s.pool.CancelTask(ctx, req.TaskId); err != nil {
		return nil, poolError(err)
	}
	log.Info().Str("task_id", req.TaskId).Msg("task cancelled on node")
	return &computev1.TaskAck{Accepted: true}, nil
}

func (s *AgentServer) AllocateMemory(ctx context.Context, req *computev1.MemoryAllocRequest) (*computev1.MemoryAllocResponse, error) {
	if err := validateAll(ctx, "AllocateMemory", []validationCheck{
		newCheck("size_bytes", func() error { return validator.ValidateMemorySize(req.SizeBytes) }),
		newCheck("replication_factor", func() error { return validator.ValidateReplicationFactor(req.ReplicationFactor) }),
	}); err != nil {
		return nil, err
	}
	if err := s.poolUnavailable(); err != nil {
		return nil, err
	}

	alloc, err := s.pool.AllocateRAM(ctx, req.NodeId, req.SizeBytes)
	if err != nil {
		log.Warn().Err(err).Uint64("size_bytes", req.SizeBytes).Msg("RAM allocation failed")
		return nil, poolError(err)
	}

	log.Info().
		Str("allocation_id", alloc.ID).
		Str("node_id", alloc.NodeID).
		Uint64("size_bytes", alloc.SizeBytes).
		Msg("RAM pooled from node")

	return &computev1.MemoryAllocResponse{
		Success: true,
		Handle: &computev1.MemoryHandle{
			AllocationId: alloc.ID,
			NodeId:       alloc.NodeID,
			SizeBytes:    alloc.SizeBytes,
		},
	}, nil
}

func (s *AgentServer) AllocateGPUMemory(ctx context.Context, req *computev1.GPUMemoryAllocRequest) (*computev1.GPUMemoryAllocResponse, error) {
	if err := validateAll(ctx, "AllocateGPUMemory", []validationCheck{
		newCheck("size_bytes", func() error { return validator.ValidateGPUMemorySize(req.SizeBytes) }),
		newCheck("gpu_device_index", func() error { return validator.ValidateGPUDeviceIndex(req.GpuDeviceIndex) }),
	}); err != nil {
		return nil, err
	}
	if err := s.poolUnavailable(); err != nil {
		return nil, err
	}

	alloc, err := s.pool.AllocateVRAM(ctx, req.NodeId, req.SizeBytes, req.GpuDeviceIndex)
	if err != nil {
		log.Warn().Err(err).Uint64("size_bytes", req.SizeBytes).Msg("VRAM allocation failed")
		return nil, poolError(err)
	}

	log.Info().
		Str("allocation_id", alloc.ID).
		Str("node_id", alloc.NodeID).
		Int32("gpu", alloc.GPUIndex).
		Uint64("size_bytes", alloc.SizeBytes).
		Msg("VRAM pooled from node")

	return &computev1.GPUMemoryAllocResponse{
		Success: true,
		Handle: &computev1.GPUHandle{
			AllocationId:   alloc.ID,
			NodeId:         alloc.NodeID,
			GpuDeviceIndex: alloc.GPUIndex,
			SizeBytes:      alloc.SizeBytes,
		},
	}, nil
}

func (s *AgentServer) WriteMemory(ctx context.Context, req *computev1.WriteMemoryRequest) (*computev1.WriteMemoryResponse, error) {
	if err := s.poolUnavailable(); err != nil {
		return nil, err
	}
	written, err := s.pool.WriteMemory(ctx, req.AllocationId, req.Offset, req.Data)
	if err != nil {
		return nil, poolError(err)
	}
	return &computev1.WriteMemoryResponse{Success: true, BytesWritten: written}, nil
}

func (s *AgentServer) ReadMemory(ctx context.Context, req *computev1.ReadMemoryRequest) (*computev1.ReadMemoryResponse, error) {
	if err := s.poolUnavailable(); err != nil {
		return nil, err
	}
	data, err := s.pool.ReadMemory(ctx, req.AllocationId, req.Offset, req.Length)
	if err != nil {
		return nil, poolError(err)
	}
	return &computev1.ReadMemoryResponse{Success: true, Data: data}, nil
}

func (s *AgentServer) FreeMemory(ctx context.Context, req *computev1.FreeMemoryRequest) (*computev1.FreeMemoryResponse, error) {
	if err := s.poolUnavailable(); err != nil {
		return nil, err
	}
	if err := s.pool.FreeAllocation(ctx, req.AllocationId); err != nil {
		return nil, poolError(err)
	}
	log.Info().Str("allocation_id", req.AllocationId).Msg("pooled RAM released")
	return &computev1.FreeMemoryResponse{Success: true}, nil
}

func (s *AgentServer) FreeGPUMemory(ctx context.Context, req *computev1.FreeGPUMemoryRequest) (*computev1.FreeGPUMemoryResponse, error) {
	if err := s.poolUnavailable(); err != nil {
		return nil, err
	}
	if err := s.pool.FreeAllocation(ctx, req.AllocationId); err != nil {
		return nil, poolError(err)
	}
	log.Info().Str("allocation_id", req.AllocationId).Msg("pooled VRAM released")
	return &computev1.FreeGPUMemoryResponse{Success: true}, nil
}
