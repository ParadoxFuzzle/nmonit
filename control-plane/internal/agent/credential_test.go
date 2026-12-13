package agent

import (
	"context"
	"testing"
	"time"

	computev1 "github.com/ParadoxFuzzle/control-plane/gen/compute/v1"
	"github.com/ParadoxFuzzle/control-plane/internal/pool"
	"github.com/ParadoxFuzzle/control-plane/internal/registry"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// registerWithTTL registers one node through the gRPC handler with the given
// credential lifetime (0 = no expiry).
func registerWithTTL(t *testing.T, ttl time.Duration) (*registry.NodeRegistry, *AgentServer, *computev1.RegisterResponse) {
	t.Helper()
	reg := registry.NewNodeRegistry()
	s := NewAgentServer(reg, pool.New(reg, ""), "cluster-test", "localhost:9000", "")
	s.SetNodeTokenTTL(ttl)
	resp, err := s.Register(context.Background(), &computev1.RegisterRequest{
		NodeId:       "node-ttl",
		AgentVersion: "0.1.0",
		Resources:    &computev1.NodeResources{NodeId: "node-ttl", Hostname: "worker-ttl"},
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	return reg, s, resp
}

func TestRegisterAnnouncesCredentialLifetime(t *testing.T) {
	reg, _, resp := registerWithTTL(t, time.Hour)
	if resp.NodeToken == "" {
		t.Fatal("expected a per-node credential")
	}
	if want := int64(3600); resp.NodeTokenTtlSeconds != want {
		t.Errorf("NodeTokenTtlSeconds = %d, want %d", resp.NodeTokenTtlSeconds, want)
	}

	cred, ok := reg.Credential("node-ttl")
	if !ok {
		t.Fatal("node must be registered")
	}
	if !cred.Usable(time.Now()) {
		t.Error("a freshly issued credential must be usable")
	}
	if remaining := time.Until(cred.ExpiresAt); remaining < 50*time.Minute || remaining > time.Hour {
		t.Errorf("credential expires in %v, want about an hour", remaining)
	}
}

func TestRegisterWithoutTTLIssuesNonexpiringCredential(t *testing.T) {
	reg, _, resp := registerWithTTL(t, 0)
	if resp.NodeTokenTtlSeconds != 0 {
		t.Errorf("NodeTokenTtlSeconds = %d, want 0", resp.NodeTokenTtlSeconds)
	}
	cred, _ := reg.Credential("node-ttl")
	if !cred.ExpiresAt.IsZero() {
		t.Errorf("ExpiresAt = %v, want the zero time", cred.ExpiresAt)
	}
	if !cred.Usable(time.Now().Add(10 * 365 * 24 * time.Hour)) {
		t.Error("a credential issued without a TTL must not expire")
	}
}

func TestRevokedCredentialEndsTheHeartbeatStream(t *testing.T) {
	reg, s, _ := registerWithTTL(t, time.Hour)
	if err := s.rejectUnusableCredential("node-ttl"); err != nil {
		t.Fatalf("a live credential must not reject the stream: %v", err)
	}

	conn := reg.ConnectionID("node-ttl")
	if _, ok := reg.RevokeCredential("node-ttl"); !ok {
		t.Fatal("expected the node to be registered")
	}

	err := s.rejectUnusableCredential("node-ttl")
	if got := status.Code(err); got != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v (err=%v)", got, err)
	}

	// The stream is detached, not the node: it stays visible until it
	// re-registers with the fresh credential.
	if got := len(reg.GetAll()); got != 1 {
		t.Errorf("registered nodes = %d, want 1", got)
	}
	if reg.UpdateHeartbeat("node-ttl", conn, nil, nil) {
		t.Error("the detached heartbeat stream must not update the node")
	}
}

func TestExpiredCredentialEndsTheHeartbeatStream(t *testing.T) {
	reg := registry.NewNodeRegistry()
	s := NewAgentServer(reg, pool.New(reg, ""), "cluster-test", "localhost:9000", "")
	reg.RegisterWithCredential("node-ttl", "node-ttl:9100",
		&computev1.NodeResources{NodeId: "node-ttl"},
		registry.NodeCredential{Token: "stale", ExpiresAt: time.Now().Add(-time.Minute)})

	err := s.rejectUnusableCredential("node-ttl")
	if got := status.Code(err); got != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated for an expired credential, got %v", got)
	}
	if got := len(reg.GetAll()); got != 1 {
		t.Errorf("registered nodes = %d, want the node to stay registered", got)
	}
}

func TestRejectUnusableCredentialIgnoresUnknownNodes(t *testing.T) {
	reg := registry.NewNodeRegistry()
	s := NewAgentServer(reg, pool.New(reg, ""), "cluster-test", "localhost:9000", "")
	if err := s.rejectUnusableCredential("ghost"); err != nil {
		t.Errorf("unknown node must not be rejected: %v", err)
	}
}
