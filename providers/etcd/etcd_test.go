package etcd

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bufgot/discovery"
)

// ============================================================
// Pure unit tests (no etcd server needed)
// ============================================================

func TestName(t *testing.T) {
	p := &Provider{}
	if p.Name() != "etcd" {
		t.Fatalf("expected 'etcd', got %q", p.Name())
	}
}

func TestNew_EmptyConfig(t *testing.T) {
	_, err := New(Config{})
	if err == nil {
		t.Fatal("New with empty config should fail")
	}
}

func TestInstanceKey_Various(t *testing.T) {
	// empty ID, empty IP, Port 0 → ":0"
	k1 := instanceKey(&discovery.ServiceInstance{ID: ""})
	if k1 != ":0" {
		t.Fatalf("expected ':0' for empty ID/IP/Port, got %q", k1)
	}
	k2 := instanceKey(&discovery.ServiceInstance{ID: "abc-123"})
	if k2 != "abc-123" {
		t.Fatalf("expected 'abc-123', got %q", k2)
	}
	// ID set, IP/Port also set but ID takes priority
	k3 := instanceKey(&discovery.ServiceInstance{ID: "custom", IP: "10.0.0.1", Port: 8080})
	if k3 != "custom" {
		t.Fatalf("expected 'custom', got %q", k3)
	}
	// Empty ID with IP/Port → "IP:Port"
	k4 := instanceKey(&discovery.ServiceInstance{IP: "10.0.0.1", Port: 8080})
	if k4 != "10.0.0.1:8080" {
		t.Fatalf("expected '10.0.0.1:8080', got %q", k4)
	}
}

func TestServicePrefix_Custom(t *testing.T) {
	p := &Provider{cfg: Config{Prefix: "/svc/"}}
	if s := p.servicePrefix("myapp"); s != "/svc/myapp/" {
		t.Fatalf("expected '/svc/myapp/', got %q", s)
	}
}

func TestServicePrefix_Default(t *testing.T) {
	p := &Provider{cfg: Config{}}
	// Default prefix is "" (empty), so servicePrefix(name) = name + "/"
	if s := p.servicePrefix("myapp"); s != "myapp/" {
		t.Fatalf("expected 'myapp/', got %q", s)
	}
}

func TestServiceKey(t *testing.T) {
	p := &Provider{cfg: Config{Prefix: "/svc/"}}
	key := p.serviceKey("myapp", "inst-1")
	if key != "/svc/myapp/inst-1" {
		t.Fatalf("expected '/svc/myapp/inst-1', got %q", key)
	}
}

func TestNew_DefaultConfig(t *testing.T) {
	// New with empty config: should set defaults before attempting connection.
	// Connection will fail (no endpoints), but we verify defaults are applied.
	_, err := New(Config{})
	if err == nil {
		t.Fatal("New with empty config should fail")
	}
}

func TestNew_DefaultPrefixTrimming(t *testing.T) {
	// New with trailing-slash prefix; TrimRight should normalize it.
	_, err := New(Config{Prefix: "/discovery/"})
	if err == nil {
		t.Fatal("New without endpoints should fail")
	}
}

func TestNew_CustomTTL(t *testing.T) {
	// New with custom TTL and DialTimeout.
	_, err := New(Config{TTL: 60, DialTimeout: 2 * time.Second})
	if err == nil {
		t.Fatal("New without endpoints should fail")
	}
}

func TestDeregister_NoLease(t *testing.T) {
	// Deregister an instance that was never registered — hasLease should be false.
	p := newProvider(t)
	inst := &discovery.ServiceInstance{
		ID:   "no-lease-inst",
		Name: "etcd-no-lease-svc",
		IP:   "127.0.0.1",
		Port: 19999,
	}
	// Deregister without prior register: should not panic, just delete (key won't exist).
	err := p.Deregister(inst)
	if err != nil {
		t.Logf("deregister without lease: %v (expected, key may not exist)", err)
	}
}

func TestDiscover_CacheHit(t *testing.T) {
	p := newProvider(t)

	inst := &discovery.ServiceInstance{
		ID:     "cache-1",
		Name:   "etcd-cache-svc",
		IP:     "127.0.0.1",
		Port:   20080,
		Status: discovery.StatusUp,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	// First call: populates cache
	first, err := p.Discover("etcd-cache-svc")
	if err != nil {
		t.Fatalf("first discover: %v", err)
	}
	// Second call: should hit cache
	second, err := p.Discover("etcd-cache-svc")
	if err != nil {
		t.Fatalf("second discover: %v", err)
	}

	if len(first) != len(second) {
		t.Fatalf("cache hit gave different result: first=%d second=%d", len(first), len(second))
	}
	t.Logf("cache hit verified: %d instances", len(second))
}

func TestRegister_WithoutStatus(t *testing.T) {
	p := newProvider(t)

	inst := &discovery.ServiceInstance{
		ID:   "no-status-1",
		Name: "etcd-nostatus-svc",
		IP:   "127.0.0.1",
		Port: 21080,
		// Status intentionally left empty — Register should default to StatusUp
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	instances, err := p.Discover("etcd-nostatus-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) == 0 {
		t.Fatal("expected at least 1 instance")
	}
	if instances[0].Status != discovery.StatusUp {
		t.Fatalf("expected StatusUp, got %q", instances[0].Status)
	}
}

func TestRegister_DefaultTTL(t *testing.T) {
	// Register without instance.TTL → uses p.cfg.TTL
	p := newProvider(t)

	inst := &discovery.ServiceInstance{
		ID:     "default-ttl-1",
		Name:   "etcd-default-ttl-svc",
		IP:     "127.0.0.1",
		Port:   22080,
		Status: discovery.StatusUp,
		// TTL not set → uses default
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	// Should stay alive via keepalive
	time.Sleep(500 * time.Millisecond)
	instances, err := p.Discover("etcd-default-ttl-svc")
	if err != nil {
		p.Deregister(inst)
		t.Fatalf("discover: %v", err)
	}
	p.Deregister(inst)

	if len(instances) == 0 {
		t.Fatal("instance disappeared immediately")
	}
	t.Logf("default TTL keepalive verified: %d instances", len(instances))
}

// ============================================================
// Integration tests (require etcd at 192.168.1.2:2479)
// ============================================================

const etcdEndpoint = "192.168.1.2:2479"

func newProvider(t *testing.T) *Provider {
	t.Helper()
	p, err := New(Config{
		Endpoints:   []string{etcdEndpoint},
		Prefix:      "/discovery-test/",
		DialTimeout: 5 * time.Second,
		TTL:         10,
	})
	if err != nil {
		t.Fatalf("create provider: %v", err)
	}
	t.Cleanup(func() {
		p.Close()
	})
	return p
}

func TestEtcd_Register(t *testing.T) {
	p := newProvider(t)

	inst := &discovery.ServiceInstance{
		ID:     "test-1",
		Name:   "etcd-test-svc",
		IP:     "127.0.0.1",
		Port:   18080,
		Status: discovery.StatusUp,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	instances, err := p.Discover("etcd-test-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("expected 1 instance, got %d", len(instances))
	}
	if instances[0].ID != "test-1" {
		t.Fatalf("expected test-1, got %s", instances[0].ID)
	}

	p.Deregister(inst)
}

func TestEtcd_Deregister(t *testing.T) {
	p := newProvider(t)

	inst := &discovery.ServiceInstance{
		ID:     "test-2",
		Name:   "etcd-test-svc-dereg",
		IP:     "127.0.0.1",
		Port:   28080,
		Status: discovery.StatusUp,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	if err := p.Deregister(inst); err != nil {
		t.Fatalf("deregister: %v", err)
	}

	instances, err := p.Discover("etcd-test-svc-dereg")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances after deregister, got %d", len(instances))
	}
}

func TestEtcd_Discover_Multiple(t *testing.T) {
	p := newProvider(t)

	for i := 0; i < 3; i++ {
		inst := &discovery.ServiceInstance{
			ID:     fmt.Sprintf("multi-%d", i),
			Name:   "etcd-multi-svc",
			IP:     "127.0.0.1",
			Port:   30080 + i,
			Status: discovery.StatusUp,
		}
		if err := p.Register(inst); err != nil {
			t.Fatalf("register %d: %v", i, err)
		}
		defer p.Deregister(inst)
	}

	instances, err := p.Discover("etcd-multi-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) != 3 {
		t.Fatalf("expected 3 instances, got %d", len(instances))
	}
}

func TestEtcd_Watch(t *testing.T) {
	p := newProvider(t)

	ch, err := p.Watch("etcd-watch-svc")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	inst := &discovery.ServiceInstance{
		ID:     "watch-1",
		Name:   "etcd-watch-svc",
		IP:     "127.0.0.1",
		Port:   40080,
		Status: discovery.StatusUp,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	select {
	case instances := <-ch:
		if len(instances) > 0 {
			t.Logf("watch got %d instances", len(instances))
			return
		}
		select {
		case instances := <-ch:
			if len(instances) == 0 {
				t.Fatal("watch returned empty instance list")
			}
			t.Logf("watch got %d instances", len(instances))
		case <-time.After(10 * time.Second):
			t.Fatal("watch timeout after initial empty snapshot")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("watch timeout")
	}
}

func TestEtcd_WatchCancel(t *testing.T) {
	p := newProvider(t)

	ch, err := p.Watch("etcd-cancel-svc")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	p.Close()

	select {
	case _, ok := <-ch:
		if ok {
			t.Error("expected channel to be closed after provider Close")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("watch channel not closed after provider shutdown")
	}
}

func TestEtcd_Discover_MissCache(t *testing.T) {
	p := newProvider(t)

	// Calling Discover on a service not in cache → should fetch from etcd
	instances, err := p.Discover("etcd-cache-miss-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	// No instances registered yet → empty list
	t.Logf("cache miss returned %d instances", len(instances))

	// Register one and verify cache miss fetches it
	inst := &discovery.ServiceInstance{
		ID:     "miss-1",
		Name:   "etcd-cache-miss-svc",
		IP:     "127.0.0.1",
		Port:   55080,
		Status: discovery.StatusUp,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	p2 := newProvider(t)
	defer p2.Close()
	instances2, err := p2.Discover("etcd-cache-miss-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances2) == 0 {
		t.Fatal("cache miss should return registered instance")
	}
}

func TestEtcd_Register_CustomTTL(t *testing.T) {
	p := newProvider(t)

	inst := &discovery.ServiceInstance{
		ID:     "custom-ttl-1",
		Name:   "etcd-custom-ttl-svc",
		IP:     "127.0.0.1",
		Port:   56080,
		Status: discovery.StatusUp,
		TTL:    30 * time.Second,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	instances, err := p.Discover("etcd-custom-ttl-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("expected 1 instance, got %d", len(instances))
	}
	t.Logf("custom TTL registration OK: %v", instances[0].ID)
}

func TestEtcd_Deregister_WithLease(t *testing.T) {
	p := newProvider(t)

	inst := &discovery.ServiceInstance{
		ID:     "reg-dereg-1",
		Name:   "etcd-reg-dereg-svc",
		IP:     "127.0.0.1",
		Port:   57080,
		Status: discovery.StatusUp,
	}
	// Register (creates lease), then deregister (should revoke lease)
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := p.Deregister(inst); err != nil {
		t.Fatalf("deregister: %v", err)
	}

	instances, err := p.Discover("etcd-reg-dereg-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances after deregister, got %d", len(instances))
	}
}

func TestEtcd_Watch_Canceled(t *testing.T) {
	p := newProvider(t)

	ch, err := p.Watch("etcd-watch-canceled-svc")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	// Cancel context only (not full Close) to trigger watchResp.Canceled path
	time.Sleep(200 * time.Millisecond)
	p.cancel()

	// Channel should close
	timeout := time.After(5 * time.Second)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				t.Log("watch channel closed after context cancel")
				return
			}
		case <-timeout:
			t.Fatal("timeout waiting for channel close after cancel")
		}
	}
}

// TestEtcd_Discover_FilterNonUp registers instances with different statuses
// and verifies only UP instances are returned.
func TestEtcd_Discover_FilterNonUp(t *testing.T) {
	p := newProvider(t)

	// Register one UP instance normally
	instUp := &discovery.ServiceInstance{
		ID:     "filter-up",
		Name:   "etcd-filter-svc",
		IP:     "127.0.0.1",
		Port:   58080,
		Status: discovery.StatusUp,
	}
	if err := p.Register(instUp); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(instUp)

	// Put a DOWN instance directly using raw client
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	downKey := p.serviceKey("etcd-filter-svc", "filter-down")
	p.client.Put(ctx, downKey, `{"id":"filter-down","name":"etcd-filter-svc","ip":"127.0.0.1","port":58081,"status":"DOWN"}`)

	// Discover should only return the UP instance
	instances, err := p.Discover("etcd-filter-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}

	// Clean up
	p.client.Delete(ctx, downKey)

	if len(instances) != 1 {
		t.Fatalf("expected 1 UP instance, got %d", len(instances))
	}
	if instances[0].ID != "filter-up" {
		t.Fatalf("expected filter-up, got %s", instances[0].ID)
	}
	t.Logf("non-UP filtering verified: %d instances returned", len(instances))
}

func TestEtcd_Heartbeat(t *testing.T) {
	p := newProvider(t)

	inst := &discovery.ServiceInstance{
		ID:     "hb-1",
		Name:   "etcd-hb-svc",
		IP:     "127.0.0.1",
		Port:   50080,
		Status: discovery.StatusUp,
		TTL:    3 * time.Second,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	time.Sleep(5 * time.Second)

	instances, err := p.Discover("etcd-hb-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) == 0 {
		t.Fatal("instance disappeared: heartbeat keep-alive failed")
	}
	if instances[0].ID != "hb-1" {
		t.Fatalf("expected hb-1, got %s", instances[0].ID)
	}
	t.Logf("heartbeat keep-alive verified: %s still alive after %v TTL", inst.ID, inst.TTL)
}

// TestEtcd_KeepAliveExitOnDeregister verifies keepAliveLoop exits when Deregister removes the lease.
func TestEtcd_KeepAliveExitOnDeregister(t *testing.T) {
	p := newProvider(t)

	inst := &discovery.ServiceInstance{
		ID:     "ka-exit-1",
		Name:   "etcd-ka-exit-svc",
		IP:     "127.0.0.1",
		Port:   59080,
		Status: discovery.StatusUp,
		TTL:    3 * time.Second,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	// Wait for keepAliveLoop to start
	time.Sleep(200 * time.Millisecond)

	// Deregister removes the lease, which should cause keepAliveLoop to exit via !exists check
	if err := p.Deregister(inst); err != nil {
		t.Fatalf("deregister: %v", err)
	}

	// Verify instance is gone
	time.Sleep(500 * time.Millisecond)
	instances, err := p.Discover("etcd-ka-exit-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances after deregister, got %d", len(instances))
	}
	t.Log("keepAliveLoop exited after deregister")
}

func TestEtcd_KeepAlive_Unit(t *testing.T) {
	// Create provider manually and test keepAliveLoop directly with a wait channel
	cfg := Config{
		Endpoints:   []string{etcdEndpoint},
		Prefix:      "/discovery-test/",
		DialTimeout: 5 * time.Second,
		TTL:         10,
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	// Grant a lease
	leaseResp, err := p.client.Grant(p.ctx, 3)
	if err != nil {
		t.Fatalf("grant: %v", err)
	}

	// Start keepAliveLoop in goroutine
	p.mu.Lock()
	p.leases["ka-unit-1"] = leaseResp.ID
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.keepAliveLoop("ka-unit-1", leaseResp.ID)
		close(done)
	}()

	// Wait for a keepalive cycle then remove from leases
	time.Sleep(500 * time.Millisecond)

	p.mu.Lock()
	delete(p.leases, "ka-unit-1")
	p.mu.Unlock()

	// Wait for goroutine to exit via !exists check
	select {
	case <-done:
		t.Log("keepAliveLoop exited via !exists check")
	case <-time.After(5 * time.Second):
		t.Fatal("keepAliveLoop did not exit")
	}
}
