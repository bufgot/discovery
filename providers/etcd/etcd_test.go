package etcd

import (
	"fmt"
	"testing"
	"time"

	"github.com/bufgot/discovery"
)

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

	// Verify it appears in discovery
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

	// Cleanup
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

	// Register an instance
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

	// Wait for watch to pick up the change, skip initial empty snapshot
	select {
	case instances := <-ch:
		if len(instances) > 0 {
			t.Logf("watch got %d instances", len(instances))
			return
		}
		// Initial snapshot was empty, wait for next update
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

	// Close provider, watch channel should close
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

func TestEtcd_Heartbeat(t *testing.T) {
	p := newProvider(t)

	inst := &discovery.ServiceInstance{
		ID:     "hb-1",
		Name:   "etcd-hb-svc",
		IP:     "127.0.0.1",
		Port:   50080,
		Status: discovery.StatusUp,
		TTL:    3 * time.Second, // short TTL to verify keep-alive works
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	// Wait well past TTL — instance should still be alive due to keep-alive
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
