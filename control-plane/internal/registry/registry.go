// Package registry tracks the set of agent nodes connected to the control plane.
//
// The registry is the source of truth for node identity, hardware resources,
// heartbeat liveness, active tasks, and connection monotonic IDs.
//
// It is intentionally transport-agnostic: GetAll returns []*NodeInfo (deep
// copies) without JSON tags, so HTTP/REST and any future transport (CLI,
// GraphQL, etc.) can map them into whatever shape they need.
package registry

import (
	"context"
	"fmt"
	"sync"
	"time"

	computev1 "github.com/ParadoxFuzzle/control-plane/gen/compute/v1"
	"github.com/ParadoxFuzzle/control-plane/internal/metrics"
	"github.com/rs/zerolog/log"
	"google.golang.org/protobuf/proto"
)

// NodeInfo is the internal, mutable representation of a registered agent node.
// Each registered agent has one *NodeInfo that lives in registry.nodes and is
// updated in place by Register / UpdateHeartbeat. It is not returned to callers;
// use GetAll() to obtain a deep-copied NodeSummary view.
type NodeInfo struct {
	NodeID       string
	Address      string
	Resources    *computev1.NodeResources
	Utilization  *computev1.NodeUtilization
	LastBeat     time.Time
	Tasks        map[string]*computev1.TaskStatus
	ConnectionID uint64 // Monotonic counter; heartbeat stream validates against this
	// NodeToken is the per-node credential issued at registration. It is used
	// to authenticate NodeService calls to this agent and never appears in
	// NodeSummary, so REST consumers cannot read it.
	NodeToken string
	// TokenExpires is when NodeToken stops being valid; the zero value means it
	// does not expire. An expired credential is never presented, and the node is
	// asked to re-register, which mints a fresh one without restarting it.
	TokenExpires time.Time
	// TokenRevoked marks a credential an operator invalidated through
	// RevokeCredential. A revoked credential is cleared and never presented.
	TokenRevoked bool
}

// NodeCredential is a node's pooled-resource credential together with its
// lifecycle state. It is returned by Credential and is never serialised, so the
// secret cannot leak through REST responses or logs.
type NodeCredential struct {
	// Token is the credential the agent expects; empty means none was issued.
	Token string
	// ExpiresAt is when the token stops being valid (zero = never).
	ExpiresAt time.Time
	// Revoked marks an operator-invalidated credential.
	Revoked bool
}

// Expired reports whether the credential is past its expiry at now.
func (c NodeCredential) Expired(now time.Time) bool {
	return !c.ExpiresAt.IsZero() && !now.Before(c.ExpiresAt)
}

// Usable reports whether the credential may still authenticate NodeService
// calls: it is neither revoked nor expired.
func (c NodeCredential) Usable(now time.Time) bool {
	return !c.Revoked && !c.Expired(now)
}

// NodeSummary is the read-only, transport-friendly view of a registered node
// returned by GetAll. Proto fields, including the latest utilization sample,
// are deep-cloned via proto.Clone on each call so callers cannot mutate
// registry state by holding onto the returned structs. The Tasks map (and any
// internal bookkeeping it implies) is kept solely on NodeInfo and is
// intentionally omitted here.
type NodeSummary struct {
	NodeID       string
	Hostname     string
	Address      string
	LastBeat     time.Time
	CPU          *computev1.CpuResources
	Memory       *computev1.MemoryResources
	GPUs         []*computev1.GpuResources
	Utilization  *computev1.NodeUtilization
	ConnectionID uint64
}

// NodeRegistry holds state about connected agent nodes.
type NodeRegistry struct {
	mu    sync.RWMutex
	nodes map[string]*NodeInfo
}

// NewNodeRegistry returns an empty registry ready for use.
func NewNodeRegistry() *NodeRegistry {
	return &NodeRegistry{
		nodes: make(map[string]*NodeInfo),
	}
}

// Register adds or replaces a node without a credential. It is used by callers
// that do not pool node resources (and by tests); the control plane's Register
// handler uses RegisterWithToken so every real node gets its own credential.
func (r *NodeRegistry) Register(nodeID string, addr string, res *computev1.NodeResources) {
	r.RegisterWithToken(nodeID, addr, res, "")
}

// RegisterWithToken adds or replaces a node with a credential that never
// expires. It is the form used by tests and by callers that only need a token.
func (r *NodeRegistry) RegisterWithToken(nodeID string, addr string, res *computev1.NodeResources, nodeToken string) {
	r.RegisterWithCredential(nodeID, addr, res, NodeCredential{Token: nodeToken})
}

// RegisterWithCredential adds or replaces a node, bumping its ConnectionID on
// re-registration so old heartbeat streams don't accidentally remove a
// reconnected node. Re-registration replaces the stored credential — including
// its expiry and revocation state — which invalidates the previous credential
// and is how a node recovers from revocation.
//
// Panics if res is nil. Every registered node must carry NodeResources because
// GetAll returns deep-cloned copies (via proto.CloneOf) and surfaces them to
// REST/gRPC consumers. Failing loudly here surfaces a malformed Register
// request at the input boundary with a clean stack trace; the alternative —
// letting nil reach GetAll — manifests only as a much deeper runtime panic
// when proto.CloneOf blows up on a nil receiver.
func (r *NodeRegistry) RegisterWithCredential(nodeID string, addr string, res *computev1.NodeResources, cred NodeCredential) {
	if res == nil {
		panic(fmt.Sprintf("NodeRegistry.Register: nil NodeResources for node_id=%q", nodeID))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	connID := uint64(1)
	if existing, ok := r.nodes[nodeID]; ok {
		connID = existing.ConnectionID + 1
	}
	r.nodes[nodeID] = &NodeInfo{
		NodeID:       nodeID,
		Address:      addr,
		Resources:    res,
		LastBeat:     time.Now(),
		Tasks:        make(map[string]*computev1.TaskStatus),
		ConnectionID: connID,
		NodeToken:    cred.Token,
		TokenExpires: cred.ExpiresAt,
	}
	metrics.RegistrationsTotal.Inc()
	metrics.RegisteredNodes.Set(float64(len(r.nodes)))
}

// UpdateHeartbeat refreshes LastBeat on a node and replaces its task map with
// the agent's current view. Replacing (not appending) prevents unbound memory
// growth from accumulating completed tasks.
//
// It returns false when the node is no longer registered or the stream's
// connection ID is stale. Callers must treat that as a request to re-register
// rather than silently continuing to send heartbeats into a removed node.
func (r *NodeRegistry) UpdateHeartbeat(nodeID string, connID uint64, utilization *computev1.NodeUtilization, tasks []*computev1.TaskStatus) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	found := false
	if n, ok := r.nodes[nodeID]; ok && n.ConnectionID == connID {
		found = true
		n.LastBeat = time.Now()
		if utilization != nil {
			n.Utilization = proto.CloneOf[*computev1.NodeUtilization](utilization)
		}
		n.Tasks = make(map[string]*computev1.TaskStatus, len(tasks))
		for _, t := range tasks {
			n.Tasks[t.TaskId] = t
		}
	}
	metrics.HeartbeatsTotal.Inc()
	metrics.TasksRunning.Set(float64(r.totalTasksLocked()))
	return found
}

// GetAll returns a deep-copied snapshot of the registered nodes as NodeSummary.
//
// The CPU/Memory/GPUs and utilization proto fields are cloned via proto.Clone
// on each call so no caller-held reference points back into registry.nodes.
// The internal Tasks map is intentionally not exposed here.
//
// GetAll is safe under concurrent Register / UpdateHeartbeat because it holds
// r.mu.RLock for the duration of the copy. RLock allows multiple concurrent
// readers (REST handlers, future transports) but blocks writers.
func (r *NodeRegistry) GetAll() []NodeSummary {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]NodeSummary, 0, len(r.nodes))
	for _, v := range r.nodes {
		var hostname string
		var cpu *computev1.CpuResources
		var mem *computev1.MemoryResources
		var gpus []*computev1.GpuResources
		if v.Resources != nil {
			cl := proto.CloneOf[*computev1.NodeResources](v.Resources)
			hostname = cl.Hostname
			cpu = cl.Cpu
			mem = cl.Memory
			gpus = cl.Gpus
		}
		var utilization *computev1.NodeUtilization
		if v.Utilization != nil {
			utilization = proto.CloneOf[*computev1.NodeUtilization](v.Utilization)
		}
		out = append(out, NodeSummary{
			NodeID:       v.NodeID,
			Hostname:     hostname,
			Address:      v.Address,
			LastBeat:     v.LastBeat,
			CPU:          cpu,
			Memory:       mem,
			GPUs:         gpus,
			Utilization:  utilization,
			ConnectionID: v.ConnectionID,
		})
	}
	return out
}

// Remove deletes a node by ID. No-op if the ID is unknown.
func (r *NodeRegistry) Remove(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.nodes, nodeID)
	metrics.RegisteredNodes.Set(float64(len(r.nodes)))
	metrics.TasksRunning.Set(float64(r.totalTasksLocked()))
}

// RemoveIfConnectionMatches only deletes the node if its connection ID still
// matches. This prevents old heartbeat streams from removing a node that has
// already reconnected under a newer stream.
func (r *NodeRegistry) RemoveIfConnectionMatches(nodeID string, connID uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n, ok := r.nodes[nodeID]; ok && n.ConnectionID == connID {
		delete(r.nodes, nodeID)
		metrics.RegisteredNodes.Set(float64(len(r.nodes)))
		metrics.TasksRunning.Set(float64(r.totalTasksLocked()))
	}
}

// NodeToken returns the per-node credential for a node, or "" when the node is
// unknown or its credential is revoked or expired. The boolean is false only
// when the node is not registered. Callers that need to tell those cases apart
// use Credential.
func (r *NodeRegistry) NodeToken(nodeID string) (string, bool) {
	cred, ok := r.Credential(nodeID)
	if !ok {
		return "", false
	}
	if !cred.Usable(time.Now()) {
		return "", true
	}
	return cred.Token, true
}

// Credential returns a node's credential and its lifecycle state. The boolean is
// false when the node is not registered.
func (r *NodeRegistry) Credential(nodeID string) (NodeCredential, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.nodes[nodeID]
	if !ok {
		return NodeCredential{}, false
	}
	return NodeCredential{
		Token:     n.NodeToken,
		ExpiresAt: n.TokenExpires,
		Revoked:   n.TokenRevoked,
	}, true
}

// RevokeCredential invalidates a node's credential without touching the agent.
//
// The credential is cleared and marked revoked, so the control plane stops
// presenting it, and the node's ConnectionID is bumped, which makes its live
// heartbeat stream fail its next update. The agent answers that by reconnecting
// and re-registering; registration installs a fresh credential, so the node is
// usable again within one heartbeat interval and never restarts.
//
// The node itself stays registered: its inventory is still worth showing while
// it re-registers. Returns the credential state after revocation, or false when
// the node is not registered.
func (r *NodeRegistry) RevokeCredential(nodeID string) (NodeCredential, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.nodes[nodeID]
	if !ok {
		return NodeCredential{}, false
	}
	n.NodeToken = ""
	n.TokenExpires = time.Time{}
	n.TokenRevoked = true
	n.ConnectionID++
	return NodeCredential{Revoked: true}, true
}

// StaleStream detaches the node's current heartbeat stream by bumping its
// ConnectionID. The stream's deferred cleanup then leaves the node registered,
// and the agent reconnects to open a fresh one. Used when a credential has
// expired and the node must re-register to receive a new one.
func (r *NodeRegistry) StaleStream(nodeID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.nodes[nodeID]
	if !ok {
		return false
	}
	n.ConnectionID++
	return true
}

// ConnectionID returns the current connection ID for a node, or 0 if not found.
func (r *NodeRegistry) ConnectionID(nodeID string) uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if n, ok := r.nodes[nodeID]; ok {
		return n.ConnectionID
	}
	return 0
}

// totalTasksLocked returns the sum of tasks across all registered nodes.
// Caller must hold r.mu (read or write lock).
func (r *NodeRegistry) totalTasksLocked() int {
	total := 0
	for _, n := range r.nodes {
		total += len(n.Tasks)
	}
	return total
}

// StaleNodeCleanup periodically removes nodes that haven't sent a heartbeat
// within the threshold. Run in a background goroutine; cancellable via ctx.
func (r *NodeRegistry) StaleNodeCleanup(ctx context.Context, threshold time.Duration) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.mu.Lock()
			now := time.Now()
			var stale []struct {
				id    string
				since time.Duration
			}
			for id, info := range r.nodes {
				if since := now.Sub(info.LastBeat); since > threshold {
					delete(r.nodes, id)
					stale = append(stale, struct {
						id    string
						since time.Duration
					}{id: id, since: since})
				}
			}
			if len(stale) > 0 {
				metrics.StaleNodesRemoved.Add(float64(len(stale)))
				metrics.RegisteredNodes.Set(float64(len(r.nodes)))
				metrics.TasksRunning.Set(float64(r.totalTasksLocked()))
			}
			r.mu.Unlock()

			// Logging can block on stderr; do it after releasing the registry
			// lock so a slow log sink cannot stall heartbeats.
			for _, node := range stale {
				log.Warn().Str("node_id", node.id).Dur("since_last_beat", node.since).Msg("node marked offline (stale)")
			}
		}
	}
}
