// Pooling endpoints: pooled capacity, cross-node memory, and cluster tasks.
//
//	GET    /api/v1/pool                     — pooled capacity, leases and tasks
//	POST   /api/v1/allocations/memory       — reserve real RAM on a node
//	POST   /api/v1/allocations/gpu          — reserve real VRAM on a node's GPU
//	GET    /api/v1/allocations              — list leases
//	DELETE /api/v1/allocations/{id}         — release a lease
//	POST   /api/v1/allocations/{id}/write   — copy bytes into a lease
//	POST   /api/v1/allocations/{id}/read    — copy bytes out of a lease
//	GET    /api/v1/tasks                    — list scheduled tasks
//	POST   /api/v1/tasks                    — run a command on a cluster node
//	GET    /api/v1/tasks/{id}               — live task state
//	GET    /api/v1/tasks/{id}/output        — captured stdout/stderr
//	DELETE /api/v1/tasks/{id}               — cancel a task
package restapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	computev1 "github.com/ParadoxFuzzle/control-plane/gen/compute/v1"
	"github.com/ParadoxFuzzle/control-plane/internal/pool"
)

// maxRequestBodyBytes bounds request bodies for allocation and task calls.
const maxRequestBodyBytes = 32 << 20

// PoolResponse is the cluster-wide pooling view.
type PoolResponse struct {
	Totals      pool.Totals         `json:"totals"`
	Nodes       []pool.NodeCapacity `json:"nodes"`
	Allocations []pool.Allocation   `json:"allocations"`
	Tasks       []pool.TaskRecord   `json:"tasks"`
}

// AllocationRequest asks for RAM (size_bytes) or VRAM (size_bytes + gpu_index).
// GPUIndex is a pointer so an explicit 0 is distinguishable from "unset".
type AllocationRequest struct {
	SizeBytes uint64 `json:"size_bytes"`
	Size      string `json:"size,omitempty"`
	NodeID    string `json:"node_id,omitempty"`
	GPUIndex  *int32 `json:"gpu_index,omitempty"`
}

// MemoryWriteRequest carries bytes to copy into a lease.
type MemoryWriteRequest struct {
	Offset uint64 `json:"offset"`
	// Data is base64 (standard encoding) on the wire.
	Data []byte `json:"data"`
}

// MemoryWriteResponse reports how much was written.
type MemoryWriteResponse struct {
	AllocationID string `json:"allocation_id"`
	BytesWritten uint64 `json:"bytes_written"`
}

// MemoryReadRequest describes a range to copy out of a lease.
type MemoryReadRequest struct {
	Offset uint64 `json:"offset"`
	Length uint64 `json:"length"`
}

// MemoryReadResponse carries bytes read from a lease (base64 on the wire).
type MemoryReadResponse struct {
	AllocationID string `json:"allocation_id"`
	Offset       uint64 `json:"offset"`
	Data         []byte `json:"data"`
}

// TaskRequest is a cluster task submission.
type TaskRequest struct {
	Command     []string          `json:"command"`
	Env         map[string]string `json:"env,omitempty"`
	CPUs        float64           `json:"cpu_cores,omitempty"`
	MemoryBytes uint64            `json:"memory_bytes,omitempty"`
	VRAMBytes   uint64            `json:"vram_bytes,omitempty"`
	GPUIndex    int32             `json:"gpu_index,omitempty"`
	NodeID      string            `json:"node_id,omitempty"`
	JobID       string            `json:"job_id,omitempty"`
	Priority    int32             `json:"priority,omitempty"`
}

// TaskStatusResponse is the REST view of a task's live state.
type TaskStatusResponse struct {
	TaskID       string `json:"task_id"`
	NodeID       string `json:"node_id"`
	State        string `json:"state"`
	ExitCode     int32  `json:"exit_code"`
	StartedAt    string `json:"started_at,omitempty"`
	FinishedAt   string `json:"finished_at,omitempty"`
	ErrorMessage string `json:"error,omitempty"`
	// LimitsEnforced reports whether the node actually held the task to its
	// scheduled CPU and RAM (cgroup). False means it ran unthrottled.
	LimitsEnforced bool `json:"limits_enforced"`
}

// TaskOutputResponse is the REST view of captured task output.
type TaskOutputResponse struct {
	TaskID    string `json:"task_id"`
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	Truncated bool   `json:"truncated"`
}

// writeJSONError sends a JSON error body with the given status.
func writeJSONError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}

// decodeBody reads and decodes a JSON request body.
func decodeBody(w http.ResponseWriter, r *http.Request, out any) bool {
	body := http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil && !errors.Is(err, io.EOF) {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid request body: %v", err))
		return false
	}
	return true
}

// poolStatus maps pool errors onto HTTP status codes.
func poolStatus(err error) int {
	switch {
	case errors.Is(err, pool.ErrNoCapacity):
		return http.StatusInsufficientStorage // 507: the cluster is full
	case errors.Is(err, pool.ErrUnknownAllocation), errors.Is(err, pool.ErrUnknownTask):
		return http.StatusNotFound
	case errors.Is(err, pool.ErrNodeNotFound):
		return http.StatusConflict
	case errors.Is(err, pool.ErrCredentialRevoked), errors.Is(err, pool.ErrCredentialExpired):
		// The node must re-register before its resources can be pooled again.
		return http.StatusUnauthorized
	default:
		return http.StatusBadGateway // node RPC failed
	}
}

// poolReady guards handlers that need a configured pool.
func (a *APIServer) poolReady(w http.ResponseWriter) bool {
	if a.pool == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "resource pool is not configured")
		return false
	}
	return true
}

// PoolHandler serves GET /api/v1/pool.
func (a *APIServer) PoolHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(PoolResponse{
		Totals:      a.pool.Totals(),
		Nodes:       a.pool.Capacity(),
		Allocations: a.pool.Allocations(),
		Tasks:       a.pool.Tasks(),
	})
}

// AllocationsHandler serves GET /api/v1/allocations.
func (a *APIServer) AllocationsHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(a.pool.Allocations())
}

// AllocateMemoryHandler serves POST /api/v1/allocations/memory.
func (a *APIServer) AllocateMemoryHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	var req AllocationRequest
	if !decodeBody(w, r, &req) {
		return
	}
	size, err := req.resolveSize()
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	alloc, err := a.pool.AllocateRAM(r.Context(), req.NodeID, size)
	if err != nil {
		writeJSONError(w, poolStatus(err), err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(alloc)
}

// AllocateVRAMHandler serves POST /api/v1/allocations/gpu.
func (a *APIServer) AllocateVRAMHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	var req AllocationRequest
	if !decodeBody(w, r, &req) {
		return
	}
	size, err := req.resolveSize()
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	gpuIndex := int32(-1) // unspecified: let the scheduler pick the device
	if req.GPUIndex != nil {
		gpuIndex = *req.GPUIndex
	}
	alloc, err := a.pool.AllocateVRAM(r.Context(), req.NodeID, size, gpuIndex)
	if err != nil {
		writeJSONError(w, poolStatus(err), err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(alloc)
}

// FreeAllocationHandler serves DELETE /api/v1/allocations/{id}.
func (a *APIServer) FreeAllocationHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	id := r.PathValue("id")
	if err := a.pool.FreeAllocation(r.Context(), id); err != nil {
		writeJSONError(w, poolStatus(err), err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"freed": id})
}

// WriteMemoryHandler serves POST /api/v1/allocations/{id}/write.
func (a *APIServer) WriteMemoryHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	var req MemoryWriteRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if len(req.Data) == 0 {
		writeJSONError(w, http.StatusBadRequest, "data must not be empty")
		return
	}
	written, err := a.pool.WriteMemory(r.Context(), r.PathValue("id"), req.Offset, req.Data)
	if err != nil {
		writeJSONError(w, poolStatus(err), err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(MemoryWriteResponse{
		AllocationID: r.PathValue("id"),
		BytesWritten: written,
	})
}

// ReadMemoryHandler serves POST /api/v1/allocations/{id}/read.
func (a *APIServer) ReadMemoryHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	var req MemoryReadRequest
	if !decodeBody(w, r, &req) {
		return
	}
	data, err := a.pool.ReadMemory(r.Context(), r.PathValue("id"), req.Offset, req.Length)
	if err != nil {
		writeJSONError(w, poolStatus(err), err.Error())
		return
	}
	out := MemoryReadResponse{
		AllocationID: r.PathValue("id"),
		Offset:       req.Offset,
		Data:         data,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// TasksHandler serves GET /api/v1/tasks.
func (a *APIServer) TasksHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(a.pool.Tasks())
}

// SubmitTaskHandler serves POST /api/v1/tasks by scheduling onto a node.
func (a *APIServer) SubmitTaskHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	var req TaskRequest
	if !decodeBody(w, r, &req) {
		return
	}
	rec, err := a.pool.SubmitTask(r.Context(), pool.TaskSpec{
		Command:     req.Command,
		Env:         req.Env,
		CPUs:        req.CPUs,
		MemoryBytes: req.MemoryBytes,
		VRAMBytes:   req.VRAMBytes,
		GPUIndex:    req.GPUIndex,
		NodeID:      req.NodeID,
		JobID:       req.JobID,
		Priority:    req.Priority,
	})
	if err != nil {
		writeJSONError(w, poolStatus(err), err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(rec)
}

// TaskStatusHandler serves GET /api/v1/tasks/{id}.
func (a *APIServer) TaskStatusHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	status, err := a.pool.TaskStatus(r.Context(), r.PathValue("id"))
	if err != nil {
		writeJSONError(w, poolStatus(err), err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(taskStatusResponse(status))
}

// TaskOutputHandler serves GET /api/v1/tasks/{id}/output.
func (a *APIServer) TaskOutputHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	maxBytes := uint32(0)
	if v := r.URL.Query().Get("max_bytes"); v != "" {
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "max_bytes must be an integer")
			return
		}
		maxBytes = uint32(n)
	}
	out, err := a.pool.TaskOutput(r.Context(), r.PathValue("id"), maxBytes)
	if err != nil {
		writeJSONError(w, poolStatus(err), err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(TaskOutputResponse{
		TaskID:    r.PathValue("id"),
		Stdout:    out.GetStdout(),
		Stderr:    out.GetStderr(),
		Truncated: out.GetTruncated(),
	})
}

// CancelTaskHandler serves DELETE /api/v1/tasks/{id}.
func (a *APIServer) CancelTaskHandler(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w, a.tlsEnabled)
	if !a.poolReady(w) {
		return
	}
	id := r.PathValue("id")
	if err := a.pool.CancelTask(r.Context(), id); err != nil {
		writeJSONError(w, poolStatus(err), err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"cancelled": id})
}

// resolveSize accepts either size_bytes or a human size such as "512M".
func (r AllocationRequest) resolveSize() (uint64, error) {
	if r.SizeBytes > 0 && r.Size != "" {
		return 0, errors.New("provide either size_bytes or size, not both")
	}
	if r.Size != "" {
		return parseHumanSize(r.Size)
	}
	if r.SizeBytes == 0 {
		return 0, errors.New("size_bytes (or size) must be > 0")
	}
	return r.SizeBytes, nil
}

// parseHumanSize parses "512M", "4G", "1T", or a plain byte count.
func parseHumanSize(input string) (uint64, error) {
	s := strings.TrimSpace(input)
	if s == "" {
		return 0, errors.New("size must not be empty")
	}
	multiplier := uint64(1)
	switch strings.ToUpper(s[len(s)-1:]) {
	case "K":
		multiplier = 1 << 10
		s = s[:len(s)-1]
	case "M":
		multiplier = 1 << 20
		s = s[:len(s)-1]
	case "G":
		multiplier = 1 << 30
		s = s[:len(s)-1]
	case "T":
		multiplier = 1 << 40
		s = s[:len(s)-1]
	}
	value, err := strconv.ParseUint(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q", input)
	}
	if value > ^uint64(0)/multiplier {
		return 0, fmt.Errorf("size %q is too large", input)
	}
	return value * multiplier, nil
}

// taskStatusResponse maps a proto TaskStatus onto the REST shape.
func taskStatusResponse(s *computev1.TaskStatus) TaskStatusResponse {
	out := TaskStatusResponse{
		TaskID:         s.GetTaskId(),
		NodeID:         s.GetNodeId(),
		State:          taskStateName(s.GetState()),
		ExitCode:       s.GetExitCode(),
		ErrorMessage:   s.GetErrorMessage(),
		LimitsEnforced: s.GetLimitsEnforced(),
	}
	if s.GetStartedAtNs() > 0 {
		out.StartedAt = time.Unix(0, s.GetStartedAtNs()).UTC().Format(time.RFC3339Nano)
	}
	if s.GetFinishedAtNs() > 0 {
		out.FinishedAt = time.Unix(0, s.GetFinishedAtNs()).UTC().Format(time.RFC3339Nano)
	}
	return out
}

// taskStateName renders TASK_STATE_RUNNING as "running".
func taskStateName(state computev1.TaskState) string {
	name := strings.TrimPrefix(state.String(), "TASK_STATE_")
	return strings.ToLower(name)
}

// Memory payloads use encoding/json's built-in []byte handling, so the wire
// format for data is a base64 string: {"offset":0,"data":"aGVsbG8="}.
