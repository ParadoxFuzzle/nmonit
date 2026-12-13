package registry

import (
	"testing"
	"time"

	computev1 "github.com/ParadoxFuzzle/control-plane/gen/compute/v1"
)

func testResources(nodeID string) *computev1.NodeResources {
	return &computev1.NodeResources{NodeId: nodeID, Hostname: nodeID}
}

func TestCredentialExpires(t *testing.T) {
	reg := NewNodeRegistry()
	reg.RegisterWithCredential("live", "live:9100", testResources("live"), NodeCredential{
		Token:     "short-lived",
		ExpiresAt: time.Now().Add(time.Minute),
	})
	reg.RegisterWithCredential("expired", "expired:9100", testResources("expired"), NodeCredential{
		Token:     "stale",
		ExpiresAt: time.Now().Add(-time.Second),
	})

	live, ok := reg.Credential("live")
	if !ok {
		t.Fatal("node must be registered")
	}
	if !live.Usable(time.Now()) {
		t.Error("credential should be usable before it expires")
	}
	if live.Expired(time.Now()) {
		t.Error("credential should not be expired yet")
	}
	if token, ok := reg.NodeToken("live"); !ok || token != "short-lived" {
		t.Errorf("NodeToken = (%q, %v), want the live credential", token, ok)
	}

	// A past expiry is never handed out. The node is still reported as
	// registered so callers can tell it to re-register.
	stale, ok := reg.Credential("expired")
	if !ok {
		t.Fatal("an expired credential must keep the node registered")
	}
	if !stale.Expired(time.Now()) {
		t.Error("credential with a past expiry should be expired")
	}
	if stale.Usable(time.Now()) {
		t.Error("an expired credential must not be usable")
	}
	if token, ok := reg.NodeToken("expired"); !ok || token != "" {
		t.Errorf("NodeToken = (%q, %v), want an empty string for an expired credential", token, ok)
	}
}

func TestRegisterWithTokenIssuesNonexpiringCredential(t *testing.T) {
	reg := NewNodeRegistry()
	reg.RegisterWithToken("n1", "n1:9100", testResources("n1"), "forever")

	cred, ok := reg.Credential("n1")
	if !ok {
		t.Fatal("node must be registered")
	}
	if !cred.ExpiresAt.IsZero() {
		t.Errorf("ExpiresAt = %v, want the zero time", cred.ExpiresAt)
	}
	if !cred.Usable(time.Now().Add(100 * 365 * 24 * time.Hour)) {
		t.Error("a credential with no expiry must stay usable")
	}
	if cred.Revoked {
		t.Error("a freshly issued credential must not be revoked")
	}
}

func TestRevokeCredential(t *testing.T) {
	reg := NewNodeRegistry()
	reg.RegisterWithToken("n1", "n1:9100", testResources("n1"), "secret")
	before := reg.ConnectionID("n1")

	cred, ok := reg.RevokeCredential("n1")
	if !ok {
		t.Fatal("RevokeCredential must find a registered node")
	}
	if !cred.Revoked {
		t.Error("returned credential should be marked revoked")
	}
	if cred.Token != "" {
		t.Errorf("revoked credential still carries its token %q", cred.Token)
	}

	after, ok := reg.Credential("n1")
	if !ok {
		t.Fatal("a revoked node stays registered so the re-registration is visible")
	}
	if !after.Revoked || after.Token != "" {
		t.Errorf("credential after revocation = %+v, want revoked and cleared", after)
	}
	if token, ok := reg.NodeToken("n1"); !ok || token != "" {
		t.Errorf("NodeToken = (%q, %v), want an empty string", token, ok)
	}
	// The bumped connection ID is what detaches the running heartbeat stream,
	// which is what makes the agent reconnect and re-register.
	if got := reg.ConnectionID("n1"); got != before+1 {
		t.Errorf("ConnectionID = %d, want %d", got, before+1)
	}
	if reg.UpdateHeartbeat("n1", before, nil, nil) {
		t.Error("the old heartbeat stream must no longer be accepted")
	}

	// Re-registering is the recovery path: it clears the revocation and
	// installs the new credential the agent will use.
	reg.RegisterWithToken("n1", "n1:9100", testResources("n1"), "fresh")
	cred, _ = reg.Credential("n1")
	if cred.Revoked {
		t.Error("re-registration must clear the revocation")
	}
	if token, _ := reg.NodeToken("n1"); token != "fresh" {
		t.Errorf("token = %q, want fresh", token)
	}

	if _, ok := reg.RevokeCredential("missing"); ok {
		t.Error("revoking an unknown node must report failure")
	}
}

func TestStaleStreamDetachesWithoutUnregistering(t *testing.T) {
	reg := NewNodeRegistry()
	reg.Register("n1", "n1:9100", testResources("n1"))
	conn := reg.ConnectionID("n1")

	if !reg.StaleStream("n1") {
		t.Fatal("StaleStream must find a registered node")
	}
	if reg.ConnectionID("n1") == conn {
		t.Error("StaleStream must bump the connection ID")
	}
	if reg.UpdateHeartbeat("n1", conn, nil, nil) {
		t.Error("the detached stream must be rejected")
	}
	if got := len(reg.GetAll()); got != 1 {
		t.Errorf("registered nodes = %d, want the node to stay registered", got)
	}
	if reg.StaleStream("missing") {
		t.Error("StaleStream on an unknown node must report failure")
	}
}
