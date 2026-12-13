package pool

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	computev1 "github.com/ParadoxFuzzle/control-plane/gen/compute/v1"
	"github.com/ParadoxFuzzle/control-plane/internal/registry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
)

// ============================================================================
// Fake node agent: mirrors the real agent's NodeService contract
// ============================================================================

type fakeNode struct {
	computev1.UnimplementedNodeServiceServer

	nodeID string
	// ramCapacity is how much RAM this node will lend; vramCapacity is per GPU.
	ramCapacity  uint64
	vramCapacity uint64
	// gpus is the number of CUDA devices.
	gpus int

	mu    sync.Mutex
	ram   map[string][]byte
	vram  map[string]*computev1.GPUHandle
	tasks map[string]string // task id -> captured stdout
	// lastAuth is the authorization header seen on the most recent RPC.
	lastAuth string
}

func (f *fakeNode) noteAuth(ctx context.Context) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return
	}
	if values := md.Get("authorization"); len(values) > 0 {
		f.mu.Lock()
		f.lastAuth = values[0]
		f.mu.Unlock()
	}
}

func (f *fakeNode) authHeader() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastAuth
}

func (f *fakeNode) AllocateMemory(ctx context.Context, req *computev1.MemoryAllocRequest) (*computev1.MemoryAllocResponse, error) {
	f.noteAuth(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ram == nil {
		f.ram = map[string][]byte{}
	}
	var used uint64
	for _, v := range f.ram {
		used += uint64(len(v))
	}
	if used+req.GetSizeBytes() > f.ramCapacity {
		return &computev1.MemoryAllocResponse{Error: "not enough poolable RAM on this node"}, nil
	}
	f.ram[req.GetAllocationId()] = make([]byte, req.GetSizeBytes())
	return &computev1.MemoryAllocResponse{
		Success: true,
		Handle: &computev1.MemoryHandle{
			AllocationId: req.GetAllocationId(),
			NodeId:       f.nodeID,
			SizeBytes:    req.GetSizeBytes(),
		},
	}, nil
}

func (f *fakeNode) AllocateGPUMemory(_ context.Context, req *computev1.GPUMemoryAllocRequest) (*computev1.GPUMemoryAllocResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gpus == 0 || f.vramCapacity < req.GetSizeBytes() {
		return &computev1.GPUMemoryAllocResponse{Error: "no GPU had enough free VRAM"}, nil
	}
	if f.vram == nil {
		f.vram = map[string]*computev1.GPUHandle{}
	}
	device := req.GetGpuDeviceIndex()
	if device < 0 {
		device = 0
	}
	f.vram[req.GetAllocationId()] = &computev1.GPUHandle{
		AllocationId:   req.GetAllocationId(),
		NodeId:         f.nodeID,
		GpuDeviceIndex: device,
		SizeBytes:      req.GetSizeBytes(),
	}
	return &computev1.GPUMemoryAllocResponse{
		Success: true,
		Handle:  f.vram[req.GetAllocationId()],
	}, nil
}

func (f *fakeNode) WriteMemory(_ context.Context, req *computev1.WriteMemoryRequest) (*computev1.WriteMemoryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	buf, ok := f.ram[req.GetAllocationId()]
	if !ok {
		return &computev1.WriteMemoryResponse{Error: "unknown allocation"}, nil
	}
	end := req.GetOffset() + uint64(len(req.GetData()))
	if end > uint64(len(buf)) {
		return &computev1.WriteMemoryResponse{Error: "write out of range"}, nil
	}
	copy(buf[req.GetOffset():end], req.GetData())
	return &computev1.WriteMemoryResponse{Success: true, BytesWritten: uint64(len(req.GetData()))}, nil
}

func (f *fakeNode) ReadMemory(_ context.Context, req *computev1.ReadMemoryRequest) (*computev1.ReadMemoryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	buf, ok := f.ram[req.GetAllocationId()]
	if !ok {
		return &computev1.ReadMemoryResponse{Error: "unknown allocation"}, nil
	}
	end := req.GetOffset() + req.GetLength()
	if end > uint64(len(buf)) {
		return &computev1.ReadMemoryResponse{Error: "read out of range"}, nil
	}
	out := make([]byte, req.GetLength())
	copy(out, buf[req.GetOffset():end])
	return &computev1.ReadMemoryResponse{Success: true, Data: out}, nil
}

func (f *fakeNode) FreeMemory(_ context.Context, req *computev1.FreeMemoryRequest) (*computev1.FreeMemoryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.ram, req.GetAllocationId())
	return &computev1.FreeMemoryResponse{Success: true}, nil
}

func (f *fakeNode) FreeGPUMemory(_ context.Context, req *computev1.FreeGPUMemoryRequest) (*computev1.FreeGPUMemoryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.vram, req.GetAllocationId())
	return &computev1.FreeGPUMemoryResponse{Success: true}, nil
}

func (f *fakeNode) ExecuteTask(_ context.Context, req *computev1.TaskSpec) (*computev1.TaskAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tasks == nil {
		f.tasks = map[string]string{}
	}
	f.tasks[req.GetTaskId()] = "ran on " + f.nodeID
	return &computev1.TaskAck{Accepted: true}, nil
}

func (f *fakeNode) GetTaskStatus(_ context.Context, req *computev1.TaskStatusRequest) (*computev1.TaskStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.tasks[req.GetTaskId()]; !ok {
		return nil, errors.New("task not known")
	}
	return &computev1.TaskStatus{
		TaskId: req.GetTaskId(),
		NodeId: f.nodeID,
		State:  computev1.TaskState_TASK_STATE_COMPLETED,
	}, nil
}

func (f *fakeNode) TaskOutput(_ context.Context, req *computev1.TaskOutputRequest) (*computev1.TaskOutputResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out, ok := f.tasks[req.GetTaskId()]
	if !ok {
		return &computev1.TaskOutputResponse{Error: "task not known"}, nil
	}
	return &computev1.TaskOutputResponse{Success: true, Stdout: out}, nil
}

func (f *fakeNode) CancelTask(context.Context, *computev1.CancelTaskRequest) (*computev1.TaskAck, error) {
	return &computev1.TaskAck{Accepted: true}, nil
}

// ============================================================================
// Harness
// ============================================================================

// startNode runs a fake agent behind bufconn and returns a dialer for it.
func startNode(t *testing.T, node *fakeNode) func(string) (computev1.NodeServiceClient, error) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	computev1.RegisterNodeServiceServer(server, node)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	return func(string) (computev1.NodeServiceClient, error) {
		conn, err := grpc.NewClient(
			"passthrough:///bufnet",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			return nil, err
		}
		return computev1.NewNodeServiceClient(conn), nil
	}
}

// registerNode adds a node with live utilization to the registry.
func registerNode(reg *registry.NodeRegistry, nodeID string, ramTotal, ramAvail, vramTotal, vramUsed uint64, cpus int32) {
	res := &computev1.NodeResources{
		NodeId:   nodeID,
		Hostname: nodeID,
		Cpu:      &computev1.CpuResources{LogicalCores: cpus, PhysicalCores: cpus / 2},
		Memory:   &computev1.MemoryResources{TotalBytes: ramTotal},
		Gpus: []*computev1.GpuResources{
			{Index: 0, Vendor: "nvidia", Model: "Orin", VramBytes: vramTotal},
		},
	}
	reg.Register(nodeID, nodeID+":9100", res)
	reg.UpdateHeartbeat(nodeID, reg.ConnectionID(nodeID), &computev1.NodeUtilization{
		NodeId: nodeID,
		Cpu:    &computev1.CpuUtilization{OverallPercent: 10},
		Memory: &computev1.MemoryUtilization{AvailableBytes: ramAvail},
		Gpus: []*computev1.GpuUtilization{
			{Index: 0, VramTotalBytes: vramTotal, VramUsedBytes: vramUsed},
		},
	}, nil)
}

func newTestPool(t *testing.T, nodes ...*fakeNode) (*Pool, *registry.NodeRegistry) {
	t.Helper()
	reg := registry.NewNodeRegistry()
	p := New(reg, "")
	dialers := make(map[string]func(string) (computev1.NodeServiceClient, error))
	for _, n := range nodes {
		registerNode(reg, n.nodeID, 8<<30, 6<<30, 8<<30, 1<<30, 8)
		dialers[n.nodeID+":9100"] = startNode(t, n)
	}
	p.dial = func(addr string) (computev1.NodeServiceClient, error) {
		if d, ok := dialers[addr]; ok {
			return d(addr)
		}
		return nil, errors.New("no fake node for " + addr)
	}
	t.Cleanup(p.Close)
	return p, reg
}

// ============================================================================
// Capacity
// ============================================================================

func TestCapacityAggregatesNodeResources(t *testing.T) {
	node := &fakeNode{nodeID: "jetson", ramCapacity: 4 << 30}
	p, _ := newTestPool(t, node)

	caps := p.Capacity()
	if len(caps) != 1 {
		t.Fatalf("expected 1 node, got %d", len(caps))
	}
	c := caps[0]
	if !c.Reachable {
		t.Error("node with an address must be reachable")
	}
	if c.RAMFree != 6<<30 {
		t.Errorf("RAMFree = %d, want %d", c.RAMFree, uint64(6<<30))
	}
	if c.VRAMFree != 7<<30 {
		t.Errorf("VRAMFree = %d, want %d", c.VRAMFree, uint64(7<<30))
	}
	if c.CPUFreeCores != 7.2 {
		t.Errorf("CPUFreeCores = %v, want 7.2", c.CPUFreeCores)
	}

	totals := p.Totals()
	if totals.Nodes != 1 || totals.RAMTotal != 8<<30 || totals.VRAMTotal != 8<<30 {
		t.Errorf("unexpected totals: %+v", totals)
	}
}

func TestCapacityIgnoresNodesWithoutHeartbeat(t *testing.T) {
	reg := registry.NewNodeRegistry()
	reg.Register("fresh", "fresh:9100", &computev1.NodeResources{
		Memory: &computev1.MemoryResources{TotalBytes: 8 << 30},
	})
	p := New(reg, "")

	caps := p.Capacity()
	if len(caps) != 1 {
		t.Fatalf("expected 1 node, got %d", len(caps))
	}
	if caps[0].RAMFree != 0 || caps[0].CPUFreeCores != 0 {
		t.Errorf("node without a heartbeat must report no verified free capacity: %+v", caps[0])
	}
}

func TestCandidatesFilterAndOrder(t *testing.T) {
	small := &fakeNode{nodeID: "small"}
	big := &fakeNode{nodeID: "big"}
	p, reg := newTestPool(t, small, big)
	// Give "big" more free RAM by lowering "small" through a heartbeat.
	reg.UpdateHeartbeat("small", reg.ConnectionID("small"), &computev1.NodeUtilization{
		Memory: &computev1.MemoryUtilization{AvailableBytes: 1 << 30},
		Cpu:    &computev1.CpuUtilization{OverallPercent: 90},
	}, nil)

	got := p.Candidates(Placement{MemoryBytes: 2 << 30})
	if len(got) != 1 || got[0].NodeID != "big" {
		t.Fatalf("expected only big to fit 2GB, got %+v", got)
	}

	all := p.Candidates(Placement{})
	if len(all) != 2 || all[0].NodeID != "big" {
		t.Fatalf("expected big first (more free RAM), got %+v", all)
	}
}

// ============================================================================
// Allocations
// ============================================================================

func TestAllocateRAMThenWriteAndRead(t *testing.T) {
	node := &fakeNode{nodeID: "jetson", ramCapacity: 4 << 30}
	p, _ := newTestPool(t, node)

	alloc, err := p.AllocateRAM(context.Background(), "", 1<<20)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	if alloc.NodeID != "jetson" || alloc.Kind != KindRAM || alloc.SizeBytes != 1<<20 {
		t.Fatalf("unexpected allocation: %+v", alloc)
	}

	written, err := p.WriteMemory(context.Background(), alloc.ID, 16, []byte("pooled"))
	if err != nil {
		t.Fatalf("WriteMemory: %v", err)
	}
	if written != 6 {
		t.Errorf("bytes written = %d, want 6", written)
	}

	data, err := p.ReadMemory(context.Background(), alloc.ID, 16, 6)
	if err != nil {
		t.Fatalf("ReadMemory: %v", err)
	}
	if string(data) != "pooled" {
		t.Errorf("read %q, want %q", data, "pooled")
	}

	if got := len(p.Allocations()); got != 1 {
		t.Errorf("ledger holds %d allocations, want 1", got)
	}
	if err := p.FreeAllocation(context.Background(), alloc.ID); err != nil {
		t.Fatalf("FreeAllocation: %v", err)
	}
	if got := len(p.Allocations()); got != 0 {
		t.Errorf("ledger holds %d allocations after free, want 0", got)
	}
}

func TestAllocateFallsThroughToNodeWithCapacity(t *testing.T) {
	full := &fakeNode{nodeID: "a-full", ramCapacity: 1}
	roomy := &fakeNode{nodeID: "z-roomy", ramCapacity: 4 << 30}
	p, _ := newTestPool(t, full, roomy)

	// Both report free RAM, so both are candidates; the agent that cannot back
	// the allocation must be skipped rather than failing the request.
	alloc, err := p.AllocateRAM(context.Background(), "", 1<<20)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	if alloc.NodeID != "z-roomy" {
		t.Errorf("allocated on %q, want z-roomy", alloc.NodeID)
	}
}

func TestAllocateNoCapacity(t *testing.T) {
	node := &fakeNode{nodeID: "jetson", ramCapacity: 1 << 20}
	p, _ := newTestPool(t, node)

	_, err := p.AllocateRAM(context.Background(), "", 8<<30)
	if !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("expected ErrNoCapacity, got %v", err)
	}
}

func TestAllocateVRAMPinsGPU(t *testing.T) {
	node := &fakeNode{nodeID: "jetson", gpus: 1, vramCapacity: 4 << 30}
	p, _ := newTestPool(t, node)

	alloc, err := p.AllocateVRAM(context.Background(), "", 1<<30, -1)
	if err != nil {
		t.Fatalf("AllocateVRAM: %v", err)
	}
	if alloc.Kind != KindVRAM || alloc.GPUIndex != 0 {
		t.Fatalf("unexpected VRAM allocation: %+v", alloc)
	}
	if err := p.FreeAllocation(context.Background(), alloc.ID); err != nil {
		t.Fatalf("FreeAllocation: %v", err)
	}
}

func TestUnknownAllocationErrors(t *testing.T) {
	p, _ := newTestPool(t, &fakeNode{nodeID: "jetson", ramCapacity: 1 << 30})

	if _, err := p.Allocation("nope"); !errors.Is(err, ErrUnknownAllocation) {
		t.Errorf("Allocation: expected ErrUnknownAllocation, got %v", err)
	}
	if _, err := p.ReadMemory(context.Background(), "nope", 0, 1); !errors.Is(err, ErrUnknownAllocation) {
		t.Errorf("ReadMemory: expected ErrUnknownAllocation, got %v", err)
	}
	if err := p.FreeAllocation(context.Background(), "nope"); !errors.Is(err, ErrUnknownAllocation) {
		t.Errorf("FreeAllocation: expected ErrUnknownAllocation, got %v", err)
	}
}

func TestReadBeyondAllocationRejected(t *testing.T) {
	node := &fakeNode{nodeID: "jetson", ramCapacity: 1 << 20}
	p, _ := newTestPool(t, node)

	alloc, err := p.AllocateRAM(context.Background(), "", 4096)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	if _, err := p.ReadMemory(context.Background(), alloc.ID, 4000, 200); err == nil {
		t.Error("expected out-of-range read to fail")
	}
}

// ============================================================================
// Tasks
// ============================================================================

func TestSubmitTaskSchedulesOntoGPUNode(t *testing.T) {
	cpuOnly := &fakeNode{nodeID: "cpu-node"}
	gpuNode := &fakeNode{nodeID: "gpu-node", gpus: 1, vramCapacity: 8 << 30}
	p, reg := newTestPool(t, cpuOnly, gpuNode)
	// Remove the GPU from the CPU-only node so VRAM placement has one candidate.
	reg.Register("cpu-node", "cpu-node:9100", &computev1.NodeResources{
		Cpu:    &computev1.CpuResources{LogicalCores: 8},
		Memory: &computev1.MemoryResources{TotalBytes: 8 << 30},
	})

	rec, err := p.SubmitTask(context.Background(), TaskSpec{
		Command:   []string{"echo", "hi"},
		VRAMBytes: 1 << 30,
	})
	if err != nil {
		t.Fatalf("SubmitTask: %v", err)
	}
	if rec.NodeID != "gpu-node" {
		t.Errorf("task placed on %q, want gpu-node", rec.NodeID)
	}

	status, err := p.TaskStatus(context.Background(), rec.ID)
	if err != nil {
		t.Fatalf("TaskStatus: %v", err)
	}
	if status.State != computev1.TaskState_TASK_STATE_COMPLETED {
		t.Errorf("state = %v, want COMPLETED", status.State)
	}
	if status.NodeId != "gpu-node" {
		t.Errorf("status node = %q, want gpu-node", status.NodeId)
	}

	out, err := p.TaskOutput(context.Background(), rec.ID, 0)
	if err != nil {
		t.Fatalf("TaskOutput: %v", err)
	}
	if out.GetStdout() != "ran on gpu-node" {
		t.Errorf("stdout = %q", out.GetStdout())
	}
}

func TestSubmitTaskRejectsEmptyCommand(t *testing.T) {
	p, _ := newTestPool(t, &fakeNode{nodeID: "n1"})
	if _, err := p.SubmitTask(context.Background(), TaskSpec{}); err == nil {
		t.Error("expected empty command to be rejected")
	}
}

func TestSubmitTaskNoCapacity(t *testing.T) {
	p, _ := newTestPool(t, &fakeNode{nodeID: "n1"})
	_, err := p.SubmitTask(context.Background(), TaskSpec{
		Command:     []string{"echo"},
		MemoryBytes: 64 << 30,
	})
	if !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("expected ErrNoCapacity, got %v", err)
	}
}

func TestUnknownTaskErrors(t *testing.T) {
	p, _ := newTestPool(t, &fakeNode{nodeID: "n1"})
	if _, err := p.TaskStatus(context.Background(), "nope"); !errors.Is(err, ErrUnknownTask) {
		t.Errorf("TaskStatus: expected ErrUnknownTask, got %v", err)
	}
	if err := p.CancelTask(context.Background(), "nope"); !errors.Is(err, ErrUnknownTask) {
		t.Errorf("CancelTask: expected ErrUnknownTask, got %v", err)
	}
	if _, err := p.TaskOutput(context.Background(), "nope", 0); !errors.Is(err, ErrUnknownTask) {
		t.Errorf("TaskOutput: expected ErrUnknownTask, got %v", err)
	}
}

func TestNodeWithoutAddressIsNotAPlacementTarget(t *testing.T) {
	reg := registry.NewNodeRegistry()
	reg.Register("monitor-only", "", &computev1.NodeResources{
		Cpu:    &computev1.CpuResources{LogicalCores: 8},
		Memory: &computev1.MemoryResources{TotalBytes: 8 << 30},
	})
	reg.UpdateHeartbeat("monitor-only", reg.ConnectionID("monitor-only"), &computev1.NodeUtilization{
		Memory: &computev1.MemoryUtilization{AvailableBytes: 8 << 30},
		Cpu:    &computev1.CpuUtilization{OverallPercent: 1},
	}, nil)

	p := New(reg, "")
	if got := p.Candidates(Placement{}); len(got) != 0 {
		t.Fatalf("monitor-only node must not be a placement target, got %+v", got)
	}
	if _, err := p.SubmitTask(context.Background(), TaskSpec{Command: []string{"echo"}}); !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("expected ErrNoCapacity, got %v", err)
	}
}

func TestLeaseAccountingIsReflectedInCapacity(t *testing.T) {
	node := &fakeNode{nodeID: "jetson", ramCapacity: 4 << 30}
	p, _ := newTestPool(t, node)

	if _, err := p.AllocateRAM(context.Background(), "", 1<<30); err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	caps := p.Capacity()
	if len(caps) != 1 {
		t.Fatalf("expected 1 node, got %d", len(caps))
	}
	if caps[0].LeasedRAM != 1<<30 {
		t.Errorf("LeasedRAM = %d, want %d", caps[0].LeasedRAM, uint64(1<<30))
	}
	if caps[0].Leases != 1 {
		t.Errorf("Leases = %d, want 1", caps[0].Leases)
	}
	totals := p.Totals()
	if totals.LeasedRAM != 1<<30 || totals.Allocations != 1 {
		t.Errorf("unexpected totals: %+v", totals)
	}
}

func TestPoolSendsPerNodeCredential(t *testing.T) {
	node := &fakeNode{nodeID: "jetson", ramCapacity: 1 << 30}
	p, reg := newTestPool(t, node)

	// Re-register with the per-node token the control plane's Register handler
	// mints, as it does for every real node.
	reg.RegisterWithToken("jetson", "jetson:9100", &computev1.NodeResources{
		Memory: &computev1.MemoryResources{TotalBytes: 8 << 30},
		Cpu:    &computev1.CpuResources{LogicalCores: 8},
	}, "node-specific-token")
	reg.UpdateHeartbeat("jetson", reg.ConnectionID("jetson"), &computev1.NodeUtilization{
		Memory: &computev1.MemoryUtilization{AvailableBytes: 6 << 30},
		Cpu:    &computev1.CpuUtilization{OverallPercent: 0},
	}, nil)

	if _, err := p.AllocateRAM(context.Background(), "", 1<<20); err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	if got := node.authHeader(); got != "Bearer node-specific-token" {
		t.Errorf("node received %q, want the per-node credential", got)
	}
}

func TestPoolFallsBackToClusterTokenForLegacyNodes(t *testing.T) {
	node := &fakeNode{nodeID: "legacy", ramCapacity: 1 << 30}
	p, reg := newTestPool(t, node)
	p.agentToken = "cluster-wide-token"

	// Nodes registered without a credential (older agents / Register) fall back.
	if _, err := p.AllocateRAM(context.Background(), "", 1<<20); err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	if got := node.authHeader(); got != "Bearer cluster-wide-token" {
		t.Errorf("node received %q, want the cluster token", got)
	}
	if _, ok := reg.NodeToken("legacy"); !ok {
		t.Error("expected the node to be registered")
	}
}

func TestNodeTokenIsRotatedOnReRegistration(t *testing.T) {
	reg := registry.NewNodeRegistry()
	res := &computev1.NodeResources{NodeId: "n1"}

	reg.RegisterWithToken("n1", "addr", res, "first")
	if tok, _ := reg.NodeToken("n1"); tok != "first" {
		t.Fatalf("token = %q, want first", tok)
	}

	reg.RegisterWithToken("n1", "addr", res, "second")
	if tok, _ := reg.NodeToken("n1"); tok != "second" {
		t.Fatalf("token = %q after re-registration, want second", tok)
	}

	if _, ok := reg.NodeToken("missing"); ok {
		t.Error("unknown node must not report a token")
	}
}

// ============================================================================
// Node TLS configuration
// ============================================================================

// testCAPEM returns a freshly generated self-signed CA certificate in PEM form.
func testCAPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "nmonit-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestTLSOptionsRequiresCA(t *testing.T) {
	if _, err := (&TLSOptions{}).config("node:9100"); err == nil {
		t.Error("expected an error without a CA certificate")
	}
	if _, err := (&TLSOptions{CACertPEM: []byte("not a cert")}).config("node:9100"); err == nil {
		t.Error("expected an error for invalid PEM")
	}
}

func TestTLSOptionsServerNameFromAddress(t *testing.T) {
	opts := &TLSOptions{CACertPEM: testCAPEM(t)}

	cfg, err := opts.config("192.168.1.150:9100")
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	if cfg.ServerName != "192.168.1.150" {
		t.Errorf("ServerName = %q, want the address host", cfg.ServerName)
	}
	if cfg.MinVersion != tls.VersionTLS12 {
		t.Errorf("MinVersion = %x, want TLS 1.2+", cfg.MinVersion)
	}

	override := &TLSOptions{CACertPEM: testCAPEM(t), ServerName: "compute-node"}
	cfg, err = override.config("192.168.1.150:9100")
	if err != nil {
		t.Fatalf("config with override: %v", err)
	}
	if cfg.ServerName != "compute-node" {
		t.Errorf("ServerName = %q, want the override", cfg.ServerName)
	}
}

func TestTLSOptionsRejectsHalfAClientCertificate(t *testing.T) {
	opts := &TLSOptions{CACertPEM: testCAPEM(t), ClientCertPEM: []byte("cert only")}
	if _, err := opts.config("node:9100"); err == nil {
		t.Error("expected an error when only the client certificate is supplied")
	}
}

func TestSetNodeTLSEnablesTLS(t *testing.T) {
	p := New(registry.NewNodeRegistry(), "")
	if p.NodeTLSEnabled() {
		t.Fatal("TLS must be off by default")
	}
	if err := p.SetNodeTLS(&TLSOptions{CACertPEM: testCAPEM(t)}); err != nil {
		t.Fatalf("SetNodeTLS: %v", err)
	}
	if !p.NodeTLSEnabled() {
		t.Error("expected TLS to be enabled")
	}
	if err := p.SetNodeTLS(&TLSOptions{}); err == nil {
		t.Error("expected invalid TLS options to be rejected")
	}
}

func TestAllocationTimestampAndList(t *testing.T) {
	node := &fakeNode{nodeID: "jetson", ramCapacity: 1 << 30}
	p, _ := newTestPool(t, node)

	before := time.Now().UTC().Add(-time.Second)
	if _, err := p.AllocateRAM(context.Background(), "", 1024); err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	list := p.Allocations()
	if len(list) != 1 {
		t.Fatalf("expected 1 allocation, got %d", len(list))
	}
	if list[0].CreatedAt.Before(before) {
		t.Errorf("CreatedAt %v is before the request started", list[0].CreatedAt)
	}
}
