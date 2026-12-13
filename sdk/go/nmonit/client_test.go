package nmonit

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// ============================================================================
// Fake control plane
// ============================================================================

type fakeAlloc struct {
	id     string
	nodeID string
	kind   string
	gpu    int32
	data   []byte
}

// fakeCluster implements the slice of the control-plane REST API that this
// package uses, backed by in-memory byte slices.
type fakeCluster struct {
	mu         sync.Mutex
	allocs     map[string]*fakeAlloc
	writes     int
	reads      int
	allocCalls int
	apiKeys    []string
	// failStatus, when non-zero, makes allocation requests fail with it.
	failStatus  int
	failMessage string
	// poolResponse is served for GET /api/v1/pool.
	poolResponse Capacity
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{allocs: map[string]*fakeAlloc{}}
}

func (f *fakeCluster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.apiKeys = append(f.apiKeys, r.Header.Get("X-API-Key"))
	f.mu.Unlock()

	path := strings.TrimPrefix(r.URL.Path, "/")

	switch {
	case path == "api/v1/pool" && r.Method == http.MethodGet:
		f.writeJSON(w, http.StatusOK, f.poolResponse)

	case path == "api/v1/allocations" && r.Method == http.MethodGet:
		f.mu.Lock()
		out := make([]Allocation, 0, len(f.allocs))
		for _, a := range f.allocs {
			out = append(out, Allocation{ID: a.id, NodeID: a.nodeID, Kind: Kind(a.kind), SizeBytes: uint64(len(a.data)), GPUIndex: a.gpu})
		}
		f.mu.Unlock()
		f.writeJSON(w, http.StatusOK, out)

	case path == "api/v1/allocations/memory" || path == "api/v1/allocations/gpu":
		f.allocate(w, r, strings.HasSuffix(path, "/gpu"))

	case strings.HasPrefix(path, "api/v1/allocations/"):
		rest := strings.TrimPrefix(path, "api/v1/allocations/")
		id, action, _ := strings.Cut(rest, "/")
		switch {
		case action == "write" && r.Method == http.MethodPost:
			f.write(w, r, id)
		case action == "read" && r.Method == http.MethodPost:
			f.read(w, r, id)
		case action == "" && r.Method == http.MethodDelete:
			f.mu.Lock()
			_, ok := f.allocs[id]
			delete(f.allocs, id)
			f.mu.Unlock()
			if !ok {
				f.writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown allocation"})
				return
			}
			f.writeJSON(w, http.StatusOK, map[string]string{"freed": id})
		default:
			f.writeJSON(w, http.StatusNotFound, map[string]string{"error": "no route"})
		}

	default:
		f.writeJSON(w, http.StatusNotFound, map[string]string{"error": "no route"})
	}
}

func (f *fakeCluster) allocate(w http.ResponseWriter, r *http.Request, gpu bool) {
	f.mu.Lock()
	f.allocCalls++
	failStatus, failMessage := f.failStatus, f.failMessage
	f.mu.Unlock()

	if failStatus != 0 {
		f.writeJSON(w, failStatus, map[string]string{"error": failMessage})
		return
	}

	var req struct {
		SizeBytes uint64 `json:"size_bytes"`
		NodeID    string `json:"node_id"`
		GPUIndex  *int32 `json:"gpu_index"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.SizeBytes == 0 {
		f.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "size_bytes must be > 0"})
		return
	}

	node := req.NodeID
	if node == "" {
		node = "jetson"
	}
	kind := "ram"
	var gpuIndex int32
	if gpu {
		kind = "vram"
		if req.GPUIndex != nil {
			gpuIndex = *req.GPUIndex
		}
	}

	alloc := &fakeAlloc{id: "alloc-1", nodeID: node, kind: kind, gpu: gpuIndex, data: make([]byte, req.SizeBytes)}
	f.mu.Lock()
	f.allocs[alloc.id] = alloc
	f.mu.Unlock()

	f.writeJSON(w, http.StatusCreated, Allocation{
		ID: alloc.id, NodeID: alloc.nodeID, Kind: Kind(alloc.kind), SizeBytes: req.SizeBytes, GPUIndex: gpuIndex,
	})
}

func (f *fakeCluster) write(w http.ResponseWriter, r *http.Request, id string) {
	var req struct {
		Offset uint64 `json:"offset"`
		Data   []byte `json:"data"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		f.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad body"})
		return
	}

	f.mu.Lock()
	f.writes++
	alloc, ok := f.allocs[id]
	var written int
	if ok && req.Offset+uint64(len(req.Data)) <= uint64(len(alloc.data)) {
		copy(alloc.data[req.Offset:], req.Data)
		written = len(req.Data)
	}
	f.mu.Unlock()

	if !ok {
		f.writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown allocation"})
		return
	}
	if written == 0 && len(req.Data) > 0 {
		f.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "write out of range"})
		return
	}
	f.writeJSON(w, http.StatusOK, map[string]uint64{"bytes_written": uint64(written)})
}

func (f *fakeCluster) read(w http.ResponseWriter, r *http.Request, id string) {
	var req struct {
		Offset uint64 `json:"offset"`
		Length uint64 `json:"length"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		f.writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad body"})
		return
	}

	f.mu.Lock()
	f.reads++
	alloc, ok := f.allocs[id]
	var data []byte
	if ok && req.Offset+req.Length <= uint64(len(alloc.data)) {
		data = append([]byte(nil), alloc.data[req.Offset:req.Offset+req.Length]...)
	}
	f.mu.Unlock()

	if !ok {
		f.writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown allocation"})
		return
	}
	f.writeJSON(w, http.StatusOK, map[string][]byte{"data": data})
}

func (f *fakeCluster) writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (f *fakeCluster) raw(id string) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	if a, ok := f.allocs[id]; ok {
		return append([]byte(nil), a.data...)
	}
	return nil
}

func (f *fakeCluster) counters() (writes, reads, allocs int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writes, f.reads, f.allocCalls
}

// newTestClient starts a fake control plane and returns a client for it.
func newTestClient(t *testing.T, cfg func(*Config)) (*Client, *fakeCluster) {
	t.Helper()
	fake := newFakeCluster()
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	c := Config{Server: srv.URL, APIKey: "dev-key"}
	if cfg != nil {
		cfg(&c)
	}
	client, err := New(c)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return client, fake
}

// ============================================================================
// Construction
// ============================================================================

func TestNewRejectsInvalidConfig(t *testing.T) {
	cases := map[string]Config{
		"empty server":    {},
		"bad scheme":      {Server: "ftp://host:8080"},
		"tls without url": {Server: "http://host:8080", CACert: []byte("x")},
		"garbage pem":     {Server: "https://host:8080", CACert: []byte("not a cert")},
	}
	for name, cfg := range cases {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestNewDefaultsAreApplied(t *testing.T) {
	c, err := New(Config{Server: "http://127.0.0.1:1/"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.timeout != DefaultTimeout {
		t.Errorf("timeout = %v, want %v", c.timeout, DefaultTimeout)
	}
	if c.chunkSize != DefaultChunkSize {
		t.Errorf("chunkSize = %d, want %d", c.chunkSize, DefaultChunkSize)
	}
	if strings.HasSuffix(c.base.String(), "/") {
		t.Errorf("base URL should be trimmed: %q", c.base.String())
	}
}

// ============================================================================
// Allocation, read and write
// ============================================================================

func TestAllocateWriteReadRoundTrip(t *testing.T) {
	client, fake := newTestClient(t, nil)
	ctx := context.Background()

	seg, err := client.AllocateRAM(ctx, 4096, nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	if seg.ID() != "alloc-1" || seg.NodeID() != "jetson" || seg.Kind() != KindRAM {
		t.Fatalf("unexpected segment: %+v", seg.alloc)
	}
	if seg.Size() != 4096 {
		t.Errorf("Size = %d, want 4096", seg.Size())
	}

	payload := []byte("remote memory, written from a normal Go program")
	if n, err := seg.WriteAt(payload, 100); err != nil || n != len(payload) {
		t.Fatalf("WriteAt = (%d, %v), want (%d, nil)", n, err, len(payload))
	}

	got := make([]byte, len(payload))
	if n, err := seg.ReadAt(got, 100); err != nil || n != len(payload) {
		t.Fatalf("ReadAt = (%d, %v)", n, err)
	}
	if string(got) != string(payload) {
		t.Errorf("read %q, want %q", got, payload)
	}

	// The bytes really landed at the requested offset on the node.
	raw := fake.raw("alloc-1")
	if string(raw[100:100+len(payload)]) != string(payload) {
		t.Errorf("node-side bytes at offset 100 = %q", raw[100:100+len(payload)])
	}
	if raw[0] != 0 {
		t.Errorf("byte 0 should be untouched")
	}
}

func TestVRAmAllocationPinsGPU(t *testing.T) {
	client, _ := newTestClient(t, nil)
	gpu := int32(1)

	seg, err := client.AllocateVRAM(context.Background(), 1<<20, &AllocateOptions{NodeID: "jetson", GPUIndex: &gpu})
	if err != nil {
		t.Fatalf("AllocateVRAM: %v", err)
	}
	if seg.Kind() != KindVRAM {
		t.Errorf("kind = %v, want vram", seg.Kind())
	}
	if seg.GPUIndex() != 1 {
		t.Errorf("gpu = %d, want 1", seg.GPUIndex())
	}
	if _, err := seg.WriteAt([]byte("in vram"), 0); err != nil {
		t.Fatalf("WriteAt into VRAM: %v", err)
	}
}

func TestChunkedTransfersSplitRequests(t *testing.T) {
	client, fake := newTestClient(t, func(c *Config) { c.ChunkSize = 4 })

	seg, err := client.AllocateRAM(context.Background(), 32, nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}

	payload := []byte("0123456789") // 10 bytes, 4-byte chunks => 3 requests
	if n, err := seg.WriteAt(payload, 0); err != nil || n != 10 {
		t.Fatalf("WriteAt = (%d, %v)", n, err)
	}
	got := make([]byte, 10)
	if _, err := seg.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if string(got) != string(payload) {
		t.Errorf("round trip = %q, want %q", got, payload)
	}

	writes, reads, _ := fake.counters()
	if writes != 3 {
		t.Errorf("writes = %d, want 3 (chunked)", writes)
	}
	if reads != 3 {
		t.Errorf("reads = %d, want 3 (chunked)", reads)
	}
}

func TestSequentialWriterAndReader(t *testing.T) {
	client, _ := newTestClient(t, nil)
	payload := "stream this into remote memory"
	seg, err := client.AllocateRAM(context.Background(), uint64(len(payload)), nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}

	// io.Copy uses Write; prove the segment behaves like a normal sink.
	written, err := io.Copy(seg, strings.NewReader(payload))
	if err != nil {
		t.Fatalf("io.Copy into segment: %v", err)
	}
	if written != int64(len(payload)) {
		t.Errorf("copied %d bytes, want %d", written, len(payload))
	}

	if _, err := seg.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("Seek: %v", err)
	}
	got, err := io.ReadAll(seg)
	if err != nil {
		t.Fatalf("io.ReadAll: %v", err)
	}
	if string(got) != payload {
		t.Errorf("read back %q, want %q", got, payload)
	}
}

func TestSeqWritePastEndReportsRange(t *testing.T) {
	client, _ := newTestClient(t, nil)
	seg, err := client.AllocateRAM(context.Background(), 8, nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	if _, err := seg.Write(make([]byte, 9)); !errors.Is(err, ErrOutOfRange) {
		t.Errorf("sequential write past end: err = %v, want ErrOutOfRange", err)
	}
}

func TestReadAtShortReadIsEOF(t *testing.T) {
	client, _ := newTestClient(t, nil)
	seg, err := client.AllocateRAM(context.Background(), 8, nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	buf := make([]byte, 4)
	if _, err := seg.ReadAt(buf, 8); !errors.Is(err, io.EOF) {
		t.Errorf("read at end: err = %v, want io.EOF", err)
	}
	if _, err := seg.ReadAt(buf, 6); !errors.Is(err, io.EOF) {
		t.Errorf("read past end: err = %v, want io.EOF", err)
	}
}

func TestOutOfRangeIsRejectedWithoutRequest(t *testing.T) {
	client, fake := newTestClient(t, nil)
	seg, err := client.AllocateRAM(context.Background(), 16, nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	writesBefore, readsBefore, _ := fake.counters()

	if _, err := seg.WriteAt(make([]byte, 8), 12); !errors.Is(err, ErrOutOfRange) {
		t.Errorf("write past end: err = %v, want ErrOutOfRange", err)
	}
	if _, err := seg.WriteAt(make([]byte, 8), -1); !errors.Is(err, ErrOutOfRange) {
		t.Errorf("negative offset: err = %v, want ErrOutOfRange", err)
	}

	writesAfter, readsAfter, _ := fake.counters()
	if writesAfter != writesBefore || readsAfter != readsBefore {
		t.Errorf("out-of-range access should not hit the network (writes %d->%d, reads %d->%d)",
			writesBefore, writesAfter, readsBefore, readsAfter)
	}
}

func TestConcurrentWritesAtDistinctOffsets(t *testing.T) {
	client, _ := newTestClient(t, func(c *Config) { c.ChunkSize = 2 })
	seg, err := client.AllocateRAM(context.Background(), 512, nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			off := int64(i * 16)
			payload := []byte(strings.Repeat(string(rune('a'+i%26)), 16))
			if _, err := seg.WriteAt(payload, off); err != nil {
				t.Errorf("WriteAt(offset %d): %v", off, err)
			}
		}(i)
	}
	wg.Wait()

	buf := make([]byte, 16)
	for i := 0; i < 32; i++ {
		if _, err := seg.ReadAt(buf, int64(i*16)); err != nil {
			t.Fatalf("ReadAt(%d): %v", i*16, err)
		}
		want := strings.Repeat(string(rune('a'+i%26)), 16)
		if string(buf) != want {
			t.Errorf("segment[%d] = %q, want %q", i*16, buf, want)
		}
	}
}

// ============================================================================
// Lifetime
// ============================================================================

func TestFreeIsIdempotentAndClosesSegment(t *testing.T) {
	client, fake := newTestClient(t, nil)
	seg, err := client.AllocateRAM(context.Background(), 64, nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}

	if err := seg.Free(context.Background()); err != nil {
		t.Fatalf("Free: %v", err)
	}
	if _, err := seg.WriteAt([]byte("x"), 0); !errors.Is(err, ErrClosed) {
		t.Errorf("write after free: err = %v, want ErrClosed", err)
	}
	// A second Free is a no-op, so `defer seg.Close()` after an explicit Free
	// is safe.
	if err := seg.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}

	fake.mu.Lock()
	remaining := len(fake.allocs)
	fake.mu.Unlock()
	if remaining != 0 {
		t.Errorf("fake cluster still holds %d allocations", remaining)
	}
}

func TestAttachFindsExistingAllocation(t *testing.T) {
	client, _ := newTestClient(t, nil)
	seg, err := client.AllocateRAM(context.Background(), 128, nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	if _, err := seg.WriteAt([]byte("shared"), 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}

	// A second consumer attaches to the same allocation and sees the bytes.
	other, err := client.Attach(context.Background(), seg.ID())
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	buf := make([]byte, 6)
	if _, err := other.ReadAt(buf, 0); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if string(buf) != "shared" {
		t.Errorf("attached read = %q, want %q", buf, "shared")
	}

	if _, err := client.Attach(context.Background(), "missing"); !errors.Is(err, ErrUnknownAllocation) {
		t.Errorf("Attach(unknown): err = %v, want ErrUnknownAllocation", err)
	}
}

// ============================================================================
// Errors and capacity
// ============================================================================

func TestNoCapacityMapsToSentinel(t *testing.T) {
	client, fake := newTestClient(t, nil)
	fake.mu.Lock()
	fake.failStatus = http.StatusInsufficientStorage
	fake.failMessage = "no node has enough free resources: 8589934592 bytes of ram"
	fake.mu.Unlock()

	_, err := client.AllocateRAM(context.Background(), 8<<30, nil)
	if !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("err = %v, want ErrNoCapacity", err)
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusInsufficientStorage {
		t.Errorf("expected APIError with status 507, got %v", err)
	}
}

func TestUnknownAllocationMapsToSentinel(t *testing.T) {
	client, _ := newTestClient(t, nil)
	seg, err := client.AllocateRAM(context.Background(), 64, nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	if err := seg.Free(context.Background()); err != nil {
		t.Fatalf("Free: %v", err)
	}
	// The fake forgets freed allocations; the control plane answers 404.
	other, err := client.Attach(context.Background(), "alloc-1")
	if err == nil {
		_, err = other.ReadAt(make([]byte, 1), 0)
	}
	if !errors.Is(err, ErrUnknownAllocation) {
		t.Fatalf("err = %v, want ErrUnknownAllocation", err)
	}
}

func TestAPIKeyIsSentOnEveryRequest(t *testing.T) {
	client, fake := newTestClient(t, nil)
	seg, err := client.AllocateRAM(context.Background(), 64, nil)
	if err != nil {
		t.Fatalf("AllocateRAM: %v", err)
	}
	if _, err := seg.WriteAt([]byte("x"), 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.apiKeys) < 2 {
		t.Fatalf("expected at least 2 requests, got %d", len(fake.apiKeys))
	}
	for i, key := range fake.apiKeys {
		if key != "dev-key" {
			t.Errorf("request %d sent API key %q", i, key)
		}
	}
}

func TestCapacityReportsPooledResources(t *testing.T) {
	client, fake := newTestClient(t, nil)
	fake.mu.Lock()
	fake.poolResponse = Capacity{
		Totals: Totals{Nodes: 1, RAMFree: 6 << 30, VRAMFree: 7 << 30, CPUCores: 6},
		Nodes: []Node{{
			NodeID: "jetson", Hostname: "noodle", Address: "192.168.1.150:9100",
			Reachable: true, CPUCores: 6, RAMFree: 6 << 30, VRAMFree: 7 << 30,
		}},
	}
	fake.mu.Unlock()

	cap, err := client.Capacity(context.Background())
	if err != nil {
		t.Fatalf("Capacity: %v", err)
	}
	if cap.Totals.Nodes != 1 || cap.Totals.RAMFree != 6<<30 {
		t.Errorf("totals = %+v", cap.Totals)
	}
	if len(cap.Nodes) != 1 || !cap.Nodes[0].Reachable {
		t.Errorf("nodes = %+v", cap.Nodes)
	}
}
