// Package pool implements cluster-wide resource pooling.
//
// A node agent advertises the address of its NodeService when it registers.
// This package dials those addresses and actually uses the remote machine:
//
//   - RAM and VRAM allocations are real, page-backed / device-backed
//     reservations held by the agent, and can be read from and written to
//     across the network.
//   - Tasks are executed on the node that has the free CPU, RAM and VRAM to run
//     them, so work submitted to the control plane is served by the cluster's
//     hardware instead of the machine the control plane happens to run on.
//
// Free capacity comes from the latest heartbeat (the agent's own view of the
// machine). The in-memory lease ledger exists to show what the cluster is
// holding and to keep placement from piling every request onto one node; the
// agent is the authority that refuses an allocation it cannot back.
package pool

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"time"

	computev1 "github.com/ParadoxFuzzle/control-plane/gen/compute/v1"
	"github.com/ParadoxFuzzle/control-plane/internal/registry"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// Errors returned by Pool. Callers map these onto transport status codes.
var (
	// ErrNoCapacity means no node has enough free resources for the request.
	ErrNoCapacity = errors.New("no node has enough free resources")
	// ErrUnknownAllocation means the allocation ID is not in the ledger.
	ErrUnknownAllocation = errors.New("unknown allocation")
	// ErrUnknownTask means the task ID is not in the ledger.
	ErrUnknownTask = errors.New("unknown task")
	// ErrNodeNotFound means the node is not registered.
	ErrNodeNotFound = errors.New("node not registered")
	// ErrCredentialRevoked means an operator revoked the node's credential, so
	// the control plane will not present it until the node re-registers.
	ErrCredentialRevoked = errors.New("node credential revoked")
	// ErrCredentialExpired means the node's credential outlived its TTL, so the
	// control plane will not present it until the node re-registers.
	ErrCredentialExpired = errors.New("node credential expired")
)

// RPC budgets. Tasks start quickly; memory transfers can carry real payloads.
const (
	controlRPCTimeout = 30 * time.Second
	transferTimeout   = 60 * time.Second
)

// Kind is the sort of resource an allocation holds.
type Kind string

const (
	KindRAM  Kind = "ram"
	KindVRAM Kind = "vram"
)

// Allocation is a resource reservation held on a specific node.
type Allocation struct {
	ID        string    `json:"allocation_id"`
	NodeID    string    `json:"node_id"`
	Kind      Kind      `json:"kind"`
	SizeBytes uint64    `json:"size_bytes"`
	GPUIndex  int32     `json:"gpu_index,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// TaskRecord is a task the control plane scheduled onto a node.
type TaskRecord struct {
	ID        string    `json:"task_id"`
	JobID     string    `json:"job_id,omitempty"`
	NodeID    string    `json:"node_id"`
	Command   []string  `json:"command"`
	CreatedAt time.Time `json:"created_at"`
}

// GPUDeviceCapacity is the free VRAM on one device of one node.
type GPUDeviceCapacity struct {
	Index     int    `json:"index"`
	Vendor    string `json:"vendor"`
	Model     string `json:"model"`
	VRAMTotal uint64 `json:"vram_total_bytes"`
	VRAMFree  uint64 `json:"vram_free_bytes"`
}

// NodeCapacity is what one node can still lend.
type NodeCapacity struct {
	NodeID       string              `json:"node_id"`
	Hostname     string              `json:"hostname"`
	Address      string              `json:"address"`
	Reachable    bool                `json:"reachable"`
	CPUCores     int                 `json:"cpu_cores"`
	CPUFreeCores float64             `json:"cpu_free_cores"`
	RAMTotal     uint64              `json:"ram_total_bytes"`
	RAMFree      uint64              `json:"ram_free_bytes"`
	GPUs         []GPUDeviceCapacity `json:"gpus"`
	VRAMTotal    uint64              `json:"vram_total_bytes"`
	VRAMFree     uint64              `json:"vram_free_bytes"`
	LeasedRAM    uint64              `json:"leased_ram_bytes"`
	LeasedVRAM   uint64              `json:"leased_vram_bytes"`
	Leases       int                 `json:"leases"`
}

// Totals is the whole cluster's pooled capacity.
type Totals struct {
	Nodes        int     `json:"nodes"`
	CPUCores     int     `json:"cpu_cores"`
	CPUFreeCores float64 `json:"cpu_free_cores"`
	RAMTotal     uint64  `json:"ram_total_bytes"`
	RAMFree      uint64  `json:"ram_free_bytes"`
	VRAMTotal    uint64  `json:"vram_total_bytes"`
	VRAMFree     uint64  `json:"vram_free_bytes"`
	LeasedRAM    uint64  `json:"leased_ram_bytes"`
	LeasedVRAM   uint64  `json:"leased_vram_bytes"`
	Allocations  int     `json:"allocations"`
	Tasks        int     `json:"running_tasks"`
}

// Placement describes what a request needs from a node.
type Placement struct {
	CPUs        float64
	MemoryBytes uint64
	VRAMBytes   uint64
	GPUIndex    int32
	NodeID      string
}

// dialFunc builds a NodeService client for an agent address. It is a field on
// Pool so tests can substitute an in-process fake.
type dialFunc func(addr string) (computev1.NodeServiceClient, error)

// TLSOptions turns on TLS (and optionally mTLS) for control-plane -> agent
// calls. It is nil when node services are plaintext.
type TLSOptions struct {
	// CACertPEM is the CA bundle that signed the agents' node certificates.
	CACertPEM []byte
	// ClientCertPEM/ClientKeyPEM are presented to agents that require client
	// certificates (mTLS).
	ClientCertPEM []byte
	ClientKeyPEM  []byte
	// ServerName overrides the TLS server name for every node. Leave empty to
	// verify against the host part of each node's advertised address.
	ServerName string
}

// config builds the TLS client configuration for one node address.
func (o *TLSOptions) config(addr string) (*tls.Config, error) {
	if len(o.CACertPEM) == 0 {
		return nil, errors.New("node TLS requires a CA certificate")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(o.CACertPEM) {
		return nil, errors.New("node CA certificate contains no valid PEM certificate")
	}

	cfg := &tls.Config{
		RootCAs:    roots,
		MinVersion: tls.VersionTLS12,
	}
	if o.ServerName != "" {
		cfg.ServerName = o.ServerName
	} else if host, _, err := net.SplitHostPort(addr); err == nil {
		cfg.ServerName = host
	} else if addr != "" {
		cfg.ServerName = addr
	}

	switch {
	case len(o.ClientCertPEM) == 0 && len(o.ClientKeyPEM) == 0:
		// server-authenticated TLS only
	case len(o.ClientCertPEM) == 0 || len(o.ClientKeyPEM) == 0:
		return nil, errors.New("node TLS client certificate and key must be supplied together")
	default:
		cert, err := tls.X509KeyPair(o.ClientCertPEM, o.ClientKeyPEM)
		if err != nil {
			return nil, fmt.Errorf("node TLS client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

// Pool places work and allocations on cluster nodes.
type Pool struct {
	reg *registry.NodeRegistry
	// agentToken is the cluster-wide fallback secret. Nodes are normally
	// authenticated with the per-node token issued at registration.
	agentToken string
	dial       dialFunc

	mu      sync.Mutex
	nodeTLS *TLSOptions
	conns   map[string]*grpc.ClientConn
	allocs  map[string]*Allocation
	tasks   map[string]*TaskRecord
}

// SetNodeTLS makes every control-plane -> agent call use TLS with the given
// CA. Existing connections are dropped so the next call re-dials with TLS.
func (p *Pool) SetNodeTLS(opts *TLSOptions) error {
	if opts == nil {
		return nil
	}
	if _, err := opts.config("node:9100"); err != nil {
		return err
	}

	p.mu.Lock()
	for addr, conn := range p.conns {
		_ = conn.Close()
		delete(p.conns, addr)
	}
	p.nodeTLS = opts
	p.mu.Unlock()
	return nil
}

// NodeTLSEnabled reports whether node calls are made over TLS.
func (p *Pool) NodeTLSEnabled() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.nodeTLS != nil
}

// New builds a Pool over a node registry.
func New(reg *registry.NodeRegistry, agentToken string) *Pool {
	p := &Pool{
		reg:        reg,
		agentToken: agentToken,
		conns:      make(map[string]*grpc.ClientConn),
		allocs:     make(map[string]*Allocation),
		tasks:      make(map[string]*TaskRecord),
	}
	p.dial = p.grpcDial
	return p
}

// grpcDial connects to an agent's NodeService. gRPC dials lazily, so a
// temporarily unreachable node does not fail here.
func (p *Pool) grpcDial(addr string) (computev1.NodeServiceClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if conn, ok := p.conns[addr]; ok {
		return computev1.NewNodeServiceClient(conn), nil
	}

	creds := credentials.TransportCredentials(insecure.NewCredentials())
	if p.nodeTLS != nil {
		cfg, err := p.nodeTLS.config(addr)
		if err != nil {
			return nil, err
		}
		creds = credentials.NewTLS(cfg)
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("connect to node service %s: %w", addr, err)
	}
	p.conns[addr] = conn
	return computev1.NewNodeServiceClient(conn), nil
}

// Close releases pooled gRPC connections.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr, conn := range p.conns {
		_ = conn.Close()
		delete(p.conns, addr)
	}
}

// ctxFor attaches the target node's credential and a timeout to a node RPC.
//
// The per-node token issued at registration is preferred: a credential leaked
// from one node cannot be replayed against another. The cluster-wide agent
// token is only a fallback for agents that registered before per-node
// credentials existed.
//
// A revoked or expired credential is an error rather than a silently
// unauthenticated call: the node has to re-register before it can be used.
func (p *Pool) ctxFor(ctx context.Context, timeout time.Duration, nodeID string) (context.Context, context.CancelFunc, error) {
	token, err := p.tokenFor(nodeID)
	if err != nil {
		return nil, nil, err
	}
	out, cancel := context.WithTimeout(ctx, timeout)
	if token != "" {
		out = metadata.AppendToOutgoingContext(out, "authorization", "Bearer "+token)
	}
	return out, cancel, nil
}

// tokenFor resolves the credential to present to a node.
func (p *Pool) tokenFor(nodeID string) (string, error) {
	cred, ok := p.reg.Credential(nodeID)
	if !ok {
		return "", fmt.Errorf("%w: %s", ErrNodeNotFound, nodeID)
	}
	switch {
	case cred.Revoked:
		return "", fmt.Errorf("%w: node %s must re-register", ErrCredentialRevoked, nodeID)
	case cred.Expired(time.Now()):
		return "", fmt.Errorf("%w: node %s must re-register", ErrCredentialExpired, nodeID)
	case cred.Token != "":
		return cred.Token, nil
	default:
		// No per-node credential was issued (older control plane or test node).
		return p.agentToken, nil
	}
}

// lookupNode returns the registered node summary for nodeID.
func (p *Pool) lookupNode(nodeID string) (registry.NodeSummary, error) {
	for _, n := range p.reg.GetAll() {
		if n.NodeID == nodeID {
			return n, nil
		}
	}
	return registry.NodeSummary{}, fmt.Errorf("%w: %s", ErrNodeNotFound, nodeID)
}

// clientFor resolves the NodeService client for a registered node.
func (p *Pool) clientFor(nodeID string) (computev1.NodeServiceClient, error) {
	n, err := p.lookupNode(nodeID)
	if err != nil {
		return nil, err
	}
	if n.Address == "" {
		return nil, fmt.Errorf(
			"node %q advertises no node-service address (agent is running an older build)", nodeID)
	}
	return p.dial(n.Address)
}

// Capacity returns what every node can still lend, including GPU detail.
func (p *Pool) Capacity() []NodeCapacity {
	leasedRAM := make(map[string]uint64)
	leasedVRAM := make(map[string]uint64)
	leases := make(map[string]int)

	p.mu.Lock()
	for _, a := range p.allocs {
		leases[a.NodeID]++
		if a.Kind == KindVRAM {
			leasedVRAM[a.NodeID] += a.SizeBytes
		} else {
			leasedRAM[a.NodeID] += a.SizeBytes
		}
	}
	p.mu.Unlock()

	out := make([]NodeCapacity, 0, len(p.reg.GetAll()))
	for _, n := range p.reg.GetAll() {
		c := NodeCapacity{
			NodeID:     n.NodeID,
			Hostname:   n.Hostname,
			Address:    n.Address,
			Reachable:  n.Address != "",
			LeasedRAM:  leasedRAM[n.NodeID],
			LeasedVRAM: leasedVRAM[n.NodeID],
			Leases:     leases[n.NodeID],
		}
		if n.CPU != nil {
			c.CPUCores = int(n.CPU.LogicalCores)
			c.CPUFreeCores = float64(n.CPU.LogicalCores)
		}
		if n.Memory != nil {
			c.RAMTotal = n.Memory.TotalBytes
			c.RAMFree = n.Memory.TotalBytes
		}
		for _, g := range n.GPUs {
			if g == nil {
				continue
			}
			c.GPUs = append(c.GPUs, GPUDeviceCapacity{
				Index:     int(g.Index),
				Vendor:    g.Vendor,
				Model:     g.Model,
				VRAMTotal: g.VramBytes,
				VRAMFree:  g.VramBytes,
			})
		}

		// Live figures from the last heartbeat are what placement uses.
		if u := n.Utilization; u != nil {
			if u.Cpu != nil && c.CPUCores > 0 {
				used := u.Cpu.OverallPercent / 100.0
				c.CPUFreeCores = float64(c.CPUCores) * (1 - used)
			}
			if u.Memory != nil && u.Memory.AvailableBytes > 0 {
				c.RAMFree = u.Memory.AvailableBytes
			}
			for _, g := range u.Gpus {
				if g == nil {
					continue
				}
				free := g.VramTotalBytes - g.VramUsedBytes
				if g.VramTotalBytes < g.VramUsedBytes {
					free = 0
				}
				setGPUVRAM(c.GPUs, int(g.Index), g.VramTotalBytes, free)
			}
		} else {
			// No heartbeat yet: the node exists but nothing is verified free.
			c.CPUFreeCores = 0
			c.RAMFree = 0
		}

		for _, g := range c.GPUs {
			c.VRAMTotal += g.VRAMTotal
			c.VRAMFree += g.VRAMFree
		}
		out = append(out, c)
	}

	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out
}

func setGPUVRAM(gpus []GPUDeviceCapacity, index int, total, free uint64) {
	for i := range gpus {
		if gpus[i].Index == index {
			if total > 0 {
				gpus[i].VRAMTotal = total
			}
			gpus[i].VRAMFree = free
			return
		}
	}
}

// Totals aggregates pooled capacity across the cluster.
func (p *Pool) Totals() Totals {
	t := Totals{Nodes: len(p.reg.GetAll())}
	for _, c := range p.Capacity() {
		t.CPUCores += c.CPUCores
		t.CPUFreeCores += c.CPUFreeCores
		t.RAMTotal += c.RAMTotal
		t.RAMFree += c.RAMFree
		t.VRAMTotal += c.VRAMTotal
		t.VRAMFree += c.VRAMFree
		t.LeasedRAM += c.LeasedRAM
		t.LeasedVRAM += c.LeasedVRAM
	}
	p.mu.Lock()
	t.Allocations = len(p.allocs)
	t.Tasks = len(p.tasks)
	p.mu.Unlock()
	return t
}

// Candidates returns the nodes that can satisfy pl, best fit first.
func (p *Pool) Candidates(pl Placement) []NodeCapacity {
	var out []NodeCapacity
	for _, c := range p.Capacity() {
		if pl.NodeID != "" && c.NodeID != pl.NodeID {
			continue
		}
		// A node that cannot serve RPCs is not a placement target.
		if !c.Reachable {
			continue
		}
		if pl.CPUs > 0 && c.CPUFreeCores < pl.CPUs {
			continue
		}
		if pl.MemoryBytes > 0 && c.RAMFree < pl.MemoryBytes {
			continue
		}
		if pl.VRAMBytes > 0 {
			if !hasVRAM(c, pl) {
				continue
			}
		}
		out = append(out, c)
	}

	score := func(c NodeCapacity) float64 {
		switch {
		case pl.VRAMBytes > 0:
			return float64(freeVRAMOn(c, pl.GPUIndex))
		case pl.MemoryBytes > 0:
			return float64(c.RAMFree)
		case pl.CPUs > 0:
			return c.CPUFreeCores
		default:
			return float64(c.RAMFree) + float64(c.CPUFreeCores)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		si, sj := score(out[i]), score(out[j])
		if si != sj {
			return si > sj
		}
		return out[i].NodeID < out[j].NodeID
	})
	return out
}

func hasVRAM(c NodeCapacity, pl Placement) bool {
	if pl.GPUIndex >= 0 {
		return freeVRAMOn(c, pl.GPUIndex) >= pl.VRAMBytes
	}
	for _, g := range c.GPUs {
		if g.VRAMFree >= pl.VRAMBytes {
			return true
		}
	}
	return false
}

// freeVRAMOn returns free VRAM on a device (-1 = the device with the most).
func freeVRAMOn(c NodeCapacity, gpuIndex int32) uint64 {
	var best uint64
	for _, g := range c.GPUs {
		if gpuIndex >= 0 && g.Index != int(gpuIndex) {
			continue
		}
		if g.VRAMFree > best {
			best = g.VRAMFree
		}
	}
	return best
}

// chooseGPU picks a device index with at least size bytes free.
func chooseGPU(c NodeCapacity, size uint64, want int32) int32 {
	if want >= 0 {
		return want
	}
	for _, g := range c.GPUs {
		if g.VRAMFree >= size {
			return int32(g.Index)
		}
	}
	return -1
}

// AllocateRAM reserves real RAM on a node (the largest free node when nodeID
// is empty) and returns the resulting lease.
func (p *Pool) AllocateRAM(ctx context.Context, nodeID string, size uint64) (*Allocation, error) {
	return p.allocate(ctx, KindRAM, nodeID, size, -1)
}

// AllocateVRAM reserves real VRAM on a node's GPU.
func (p *Pool) AllocateVRAM(ctx context.Context, nodeID string, size uint64, gpuIndex int32) (*Allocation, error) {
	return p.allocate(ctx, KindVRAM, nodeID, size, gpuIndex)
}

func (p *Pool) allocate(ctx context.Context, kind Kind, nodeID string, size uint64, gpuIndex int32) (*Allocation, error) {
	if size == 0 {
		return nil, errors.New("size_bytes must be > 0")
	}

	pl := Placement{NodeID: nodeID, GPUIndex: -1}
	if kind == KindVRAM {
		pl.VRAMBytes = size
		pl.GPUIndex = gpuIndex
		if gpuIndex >= 0 {
			pl.VRAMBytes = size
		}
	} else {
		pl.MemoryBytes = size
	}

	candidates := p.Candidates(pl)
	if len(candidates) == 0 {
		return nil, fmt.Errorf("%w: %d bytes of %s", ErrNoCapacity, size, kind)
	}

	id := uuid.NewString()
	var lastErr error
	for _, c := range candidates {
		client, err := p.dial(c.Address)
		if err != nil {
			lastErr = err
			continue
		}
		rpcCtx, cancel, err := p.ctxFor(ctx, transferTimeout, c.NodeID)
		if err != nil {
			lastErr = err
			continue
		}
		var alloc *Allocation
		if kind == KindRAM {
			resp, err := client.AllocateMemory(rpcCtx, &computev1.MemoryAllocRequest{
				AllocationId: id,
				SizeBytes:    size,
			})
			cancel()
			if err != nil {
				lastErr = err
				continue
			}
			if !resp.GetSuccess() {
				lastErr = errors.New(resp.GetError())
				continue
			}
			alloc = &Allocation{ID: id, NodeID: c.NodeID, Kind: KindRAM, SizeBytes: size}
		} else {
			resp, err := client.AllocateGPUMemory(rpcCtx, &computev1.GPUMemoryAllocRequest{
				AllocationId:   id,
				SizeBytes:      size,
				GpuDeviceIndex: gpuIndex,
			})
			cancel()
			if err != nil {
				lastErr = err
				continue
			}
			if !resp.GetSuccess() {
				lastErr = errors.New(resp.GetError())
				continue
			}
			alloc = &Allocation{
				ID:        id,
				NodeID:    c.NodeID,
				Kind:      KindVRAM,
				SizeBytes: size,
				GPUIndex:  resp.GetHandle().GetGpuDeviceIndex(),
			}
		}
		alloc.CreatedAt = time.Now().UTC()
		p.mu.Lock()
		p.allocs[alloc.ID] = alloc
		p.mu.Unlock()
		return alloc, nil
	}

	if lastErr == nil {
		lastErr = ErrNoCapacity
	}
	return nil, fmt.Errorf("allocate %d bytes of %s: %w", size, kind, lastErr)
}

// Allocation returns a lease by ID.
func (p *Pool) Allocation(id string) (*Allocation, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	alloc, ok := p.allocs[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownAllocation, id)
	}
	clone := *alloc
	return &clone, nil
}

// Allocations lists every lease the cluster holds.
func (p *Pool) Allocations() []Allocation {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Allocation, 0, len(p.allocs))
	for _, a := range p.allocs {
		out = append(out, *a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// WriteMemory copies data into a RAM or VRAM lease.
func (p *Pool) WriteMemory(ctx context.Context, id string, offset uint64, data []byte) (uint64, error) {
	alloc, err := p.Allocation(id)
	if err != nil {
		return 0, err
	}
	client, err := p.clientFor(alloc.NodeID)
	if err != nil {
		return 0, err
	}
	rpcCtx, cancel, err := p.ctxFor(ctx, transferTimeout, alloc.NodeID)
	if err != nil {
		return 0, err
	}
	defer cancel()
	resp, err := client.WriteMemory(rpcCtx, &computev1.WriteMemoryRequest{
		AllocationId: id,
		Offset:       offset,
		Data:         data,
	})
	if err != nil {
		return 0, fmt.Errorf("write to node %s: %w", alloc.NodeID, err)
	}
	if !resp.GetSuccess() {
		return 0, errors.New(resp.GetError())
	}
	return resp.GetBytesWritten(), nil
}

// ReadMemory copies data out of a RAM or VRAM lease.
func (p *Pool) ReadMemory(ctx context.Context, id string, offset, length uint64) ([]byte, error) {
	alloc, err := p.Allocation(id)
	if err != nil {
		return nil, err
	}
	if length == 0 {
		return nil, errors.New("length must be > 0")
	}
	if offset+length > alloc.SizeBytes {
		return nil, fmt.Errorf("read of %d bytes at offset %d exceeds allocation size %d",
			length, offset, alloc.SizeBytes)
	}
	client, err := p.clientFor(alloc.NodeID)
	if err != nil {
		return nil, err
	}
	rpcCtx, cancel, err := p.ctxFor(ctx, transferTimeout, alloc.NodeID)
	if err != nil {
		return nil, err
	}
	defer cancel()
	resp, err := client.ReadMemory(rpcCtx, &computev1.ReadMemoryRequest{
		AllocationId: id,
		Offset:       offset,
		Length:       length,
	})
	if err != nil {
		return nil, fmt.Errorf("read from node %s: %w", alloc.NodeID, err)
	}
	if !resp.GetSuccess() {
		return nil, errors.New(resp.GetError())
	}
	return resp.GetData(), nil
}

// FreeAllocation releases a lease and the real memory behind it.
func (p *Pool) FreeAllocation(ctx context.Context, id string) error {
	alloc, err := p.Allocation(id)
	if err != nil {
		return err
	}
	client, err := p.clientFor(alloc.NodeID)
	if err != nil {
		return err
	}
	rpcCtx, cancel, err := p.ctxFor(ctx, controlRPCTimeout, alloc.NodeID)
	if err != nil {
		return err
	}
	defer cancel()
	var success bool
	if alloc.Kind == KindVRAM {
		resp, err := client.FreeGPUMemory(rpcCtx, &computev1.FreeGPUMemoryRequest{AllocationId: id})
		if err != nil {
			return fmt.Errorf("free VRAM on node %s: %w", alloc.NodeID, err)
		}
		success = resp.GetSuccess()
	} else {
		resp, err := client.FreeMemory(rpcCtx, &computev1.FreeMemoryRequest{AllocationId: id})
		if err != nil {
			return fmt.Errorf("free RAM on node %s: %w", alloc.NodeID, err)
		}
		success = resp.GetSuccess()
	}
	if !success {
		return fmt.Errorf("node %s did not release allocation %s", alloc.NodeID, id)
	}
	p.mu.Lock()
	delete(p.allocs, id)
	p.mu.Unlock()
	return nil
}

// TaskSpec is a request to run work somewhere in the cluster.
type TaskSpec struct {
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

// SubmitTask schedules a task onto a node and starts it there.
func (p *Pool) SubmitTask(ctx context.Context, spec TaskSpec) (*TaskRecord, error) {
	if len(spec.Command) == 0 {
		return nil, errors.New("command must contain at least the program to run")
	}
	pl := Placement{
		CPUs:        spec.CPUs,
		MemoryBytes: spec.MemoryBytes,
		VRAMBytes:   spec.VRAMBytes,
		GPUIndex:    spec.GPUIndex,
		NodeID:      spec.NodeID,
	}
	if spec.GPUIndex == 0 && spec.VRAMBytes == 0 {
		pl.GPUIndex = -1
	}

	candidates := p.Candidates(pl)
	if len(candidates) == 0 {
		return nil, fmt.Errorf("%w for task requirements (cpu=%.2f ram=%d vram=%d)",
			ErrNoCapacity, spec.CPUs, spec.MemoryBytes, spec.VRAMBytes)
	}

	taskID := uuid.NewString()
	var lastErr error
	for _, c := range candidates {
		client, err := p.dial(c.Address)
		if err != nil {
			lastErr = err
			continue
		}
		task := &computev1.TaskSpec{
			TaskId:   taskID,
			JobId:    spec.JobID,
			Command:  spec.Command,
			Env:      spec.Env,
			Priority: spec.Priority,
			Requirements: &computev1.ResourceRequirements{
				CpuCores:    float32(spec.CPUs),
				MemoryBytes: spec.MemoryBytes,
			},
		}
		if spec.VRAMBytes > 0 {
			device := chooseGPU(c, spec.VRAMBytes, pl.GPUIndex)
			task.GpuHandles = []*computev1.GPUHandle{{GpuDeviceIndex: device, SizeBytes: spec.VRAMBytes, NodeId: c.NodeID}}
		}

		rpcCtx, cancel, err := p.ctxFor(ctx, controlRPCTimeout, c.NodeID)
		if err != nil {
			lastErr = err
			continue
		}
		resp, err := client.ExecuteTask(rpcCtx, task)
		cancel()
		if err != nil {
			lastErr = fmt.Errorf("node %s: %w", c.NodeID, err)
			continue
		}
		if !resp.GetAccepted() {
			lastErr = fmt.Errorf("node %s rejected the task: %s", c.NodeID, resp.GetError())
			continue
		}

		record := &TaskRecord{
			ID:        taskID,
			JobID:     spec.JobID,
			NodeID:    c.NodeID,
			Command:   spec.Command,
			CreatedAt: time.Now().UTC(),
		}
		p.mu.Lock()
		p.tasks[taskID] = record
		p.mu.Unlock()
		return record, nil
	}

	if lastErr == nil {
		lastErr = ErrNoCapacity
	}
	return nil, fmt.Errorf("schedule task: %w", lastErr)
}

// Tasks lists scheduled tasks.
func (p *Pool) Tasks() []TaskRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]TaskRecord, 0, len(p.tasks))
	for _, t := range p.tasks {
		out = append(out, *t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out
}

func (p *Pool) taskRecord(id string) (*TaskRecord, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.tasks[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownTask, id)
	}
	clone := *t
	return &clone, nil
}

// TaskStatus asks the node for the live state of a task.
func (p *Pool) TaskStatus(ctx context.Context, id string) (*computev1.TaskStatus, error) {
	rec, err := p.taskRecord(id)
	if err != nil {
		return nil, err
	}
	client, err := p.clientFor(rec.NodeID)
	if err != nil {
		return nil, err
	}
	rpcCtx, cancel, err := p.ctxFor(ctx, controlRPCTimeout, rec.NodeID)
	if err != nil {
		return nil, err
	}
	defer cancel()
	resp, err := client.GetTaskStatus(rpcCtx, &computev1.TaskStatusRequest{TaskId: id})
	if err != nil {
		return nil, fmt.Errorf("task status on node %s: %w", rec.NodeID, err)
	}
	if resp.NodeId == "" {
		resp.NodeId = rec.NodeID
	}
	return resp, nil
}

// TaskOutput returns captured stdout/stderr for a task.
func (p *Pool) TaskOutput(ctx context.Context, id string, maxBytes uint32) (*computev1.TaskOutputResponse, error) {
	rec, err := p.taskRecord(id)
	if err != nil {
		return nil, err
	}
	client, err := p.clientFor(rec.NodeID)
	if err != nil {
		return nil, err
	}
	rpcCtx, cancel, err := p.ctxFor(ctx, transferTimeout, rec.NodeID)
	if err != nil {
		return nil, err
	}
	defer cancel()
	resp, err := client.TaskOutput(rpcCtx, &computev1.TaskOutputRequest{TaskId: id, MaxBytes: maxBytes})
	if err != nil {
		return nil, fmt.Errorf("task output on node %s: %w", rec.NodeID, err)
	}
	if !resp.GetSuccess() {
		return nil, errors.New(resp.GetError())
	}
	return resp, nil
}

// CancelTask asks the node to stop a task.
func (p *Pool) CancelTask(ctx context.Context, id string) error {
	rec, err := p.taskRecord(id)
	if err != nil {
		return err
	}
	client, err := p.clientFor(rec.NodeID)
	if err != nil {
		return err
	}
	rpcCtx, cancel, err := p.ctxFor(ctx, controlRPCTimeout, rec.NodeID)
	if err != nil {
		return err
	}
	defer cancel()
	resp, err := client.CancelTask(rpcCtx, &computev1.CancelTaskRequest{TaskId: id})
	if err != nil {
		return fmt.Errorf("cancel on node %s: %w", rec.NodeID, err)
	}
	if !resp.GetAccepted() {
		return errors.New(resp.GetError())
	}
	return nil
}
