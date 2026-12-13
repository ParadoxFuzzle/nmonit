package restapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	computev1 "github.com/ParadoxFuzzle/control-plane/gen/compute/v1"
	"github.com/ParadoxFuzzle/control-plane/internal/pool"
	"github.com/ParadoxFuzzle/control-plane/internal/registry"
)

// ============================================================================
// Sizes
// ============================================================================

func TestParseHumanSize(t *testing.T) {
	cases := []struct {
		in      string
		want    uint64
		wantErr bool
	}{
		{in: "512", want: 512},
		{in: "512K", want: 512 << 10},
		{in: "512M", want: 512 << 20},
		{in: "2g", want: 2 << 30},
		{in: "1T", want: 1 << 40},
		{in: " 64M ", want: 64 << 20},
		{in: "", wantErr: true},
		{in: "megabytes", wantErr: true},
		{in: "-5M", wantErr: true},
	}
	for _, tc := range cases {
		got, err := parseHumanSize(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Errorf("parseHumanSize(%q): expected an error, got %d", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseHumanSize(%q): %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("parseHumanSize(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestAllocationRequestResolveSize(t *testing.T) {
	if _, err := (AllocationRequest{Size: "1G"}).resolveSize(); err != nil {
		t.Errorf("size string should resolve: %v", err)
	}
	if _, err := (AllocationRequest{SizeBytes: 4096}).resolveSize(); err != nil {
		t.Errorf("size_bytes should resolve: %v", err)
	}
	// Both forms at once is ambiguous and must be rejected.
	if _, err := (AllocationRequest{SizeBytes: 4096, Size: "1G"}).resolveSize(); err == nil {
		t.Error("expected an error when both size and size_bytes are given")
	}
	if _, err := (AllocationRequest{}).resolveSize(); err == nil {
		t.Error("expected an error when no size is given")
	}
}

// ============================================================================
// Pools
// ============================================================================

func TestPoolHandlerReportsCapacity(t *testing.T) {
	reg := registry.NewNodeRegistry()
	reg.Register("jetson", "192.168.1.150:9100", &computev1.NodeResources{
		NodeId:   "jetson",
		Hostname: "jetson",
		Cpu:      &computev1.CpuResources{LogicalCores: 6, PhysicalCores: 6},
		Memory:   &computev1.MemoryResources{TotalBytes: 8 << 30},
		Gpus:     []*computev1.GpuResources{{Index: 0, Vendor: "nvidia", VramBytes: 8 << 30}},
	})
	reg.UpdateHeartbeat("jetson", reg.ConnectionID("jetson"), &computev1.NodeUtilization{
		Memory: &computev1.MemoryUtilization{AvailableBytes: 6 << 30},
		Cpu:    &computev1.CpuUtilization{OverallPercent: 25},
		Gpus:   []*computev1.GpuUtilization{{Index: 0, VramTotalBytes: 8 << 30, VramUsedBytes: 1 << 30}},
	}, nil)

	api := NewAPIServer(reg, pool.New(reg, ""), "", false)
	w := httptest.NewRecorder()
	api.PoolHandler(w, httptest.NewRequest(http.MethodGet, "/api/v1/pool", nil))

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	var resp PoolResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Totals.Nodes != 1 {
		t.Errorf("nodes = %d, want 1", resp.Totals.Nodes)
	}
	if resp.Totals.RAMFree != 6<<30 {
		t.Errorf("RAMFree = %d, want %d", resp.Totals.RAMFree, uint64(6<<30))
	}
	if resp.Totals.VRAMFree != 7<<30 {
		t.Errorf("VRAMFree = %d, want %d", resp.Totals.VRAMFree, uint64(7<<30))
	}
	if len(resp.Nodes) != 1 || !resp.Nodes[0].Reachable {
		t.Errorf("expected one reachable node, got %+v", resp.Nodes)
	}
}

func TestPoolEndpointsUnavailableWithoutPool(t *testing.T) {
	api := NewAPIServer(registry.NewNodeRegistry(), nil, "", false)

	handlers := map[string]http.HandlerFunc{
		"pool":         api.PoolHandler,
		"allocations":  api.AllocationsHandler,
		"alloc-memory": api.AllocateMemoryHandler,
		"alloc-gpu":    api.AllocateVRAMHandler,
		"tasks":        api.TasksHandler,
	}
	for name, handler := range handlers {
		w := httptest.NewRecorder()
		handler(w, httptest.NewRequest(http.MethodGet, "/api/v1/pool", nil))
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("%s: status = %d, want 503", name, w.Code)
		}
	}
}

func TestTaskStateName(t *testing.T) {
	cases := map[computev1.TaskState]string{
		computev1.TaskState_TASK_STATE_RUNNING:   "running",
		computev1.TaskState_TASK_STATE_COMPLETED: "completed",
		computev1.TaskState_TASK_STATE_FAILED:    "failed",
		computev1.TaskState_TASK_STATE_CANCELLED: "cancelled",
	}
	for state, want := range cases {
		if got := taskStateName(state); got != want {
			t.Errorf("taskStateName(%v) = %q, want %q", state, got, want)
		}
	}
}

func TestTaskStatusResponseMapping(t *testing.T) {
	out := taskStatusResponse(&computev1.TaskStatus{
		TaskId:       "t1",
		NodeId:       "jetson",
		State:        computev1.TaskState_TASK_STATE_COMPLETED,
		ExitCode:     0,
		StartedAtNs:  1_700_000_000_000_000_000,
		FinishedAtNs: 1_700_000_001_000_000_000,
	})
	if out.TaskID != "t1" || out.NodeID != "jetson" || out.State != "completed" {
		t.Fatalf("unexpected mapping: %+v", out)
	}
	if out.StartedAt == "" || out.FinishedAt == "" {
		t.Errorf("timestamps not rendered: %+v", out)
	}
}

func TestDecodeBodyRejectsUnknownFields(t *testing.T) {
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/allocations/memory",
		strings.NewReader(`{"size":"1G","bogus":true}`))
	var out AllocationRequest
	if decodeBody(w, req, &out) {
		t.Error("expected unknown fields to be rejected")
	}
	if w.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", w.Code)
	}
}

func TestDecodeBodyAcceptsKnownFields(t *testing.T) {
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/allocations/gpu",
		strings.NewReader(`{"size":"512M","node_id":"jetson","gpu_index":0}`))
	var out AllocationRequest
	if !decodeBody(w, req, &out) {
		t.Fatalf("body should decode, status %d", w.Code)
	}
	if out.GPUIndex == nil || *out.GPUIndex != 0 {
		t.Errorf("explicit gpu_index 0 must survive decoding: %+v", out)
	}
}
