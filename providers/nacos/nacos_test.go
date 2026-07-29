package nacos

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bufgot/discovery"
)

func TestNacos_RegisterDiscover(t *testing.T) {
	p := New(Config{
		ServerAddr:          "192.168.1.2:2848",
		Username:            "nacos",
		Password:            "nacos",
		Namespace:           "public",
		Group:               "DEFAULT_GROUP",
		HeartbeatInterval:   5 * time.Second,
		CacheRefreshInterval: 3 * time.Second,
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:     "nacos-test-1",
		Name:   "nacos-test-svc",
		IP:     "127.0.0.1",
		Port:   58080,
		Status: discovery.StatusUp,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	// Wait up to 5s for Nacos to index the instance
	instances := discoverWithRetry(t, p, "nacos-test-svc", 1, 5*time.Second)
	t.Logf("discovered %d instances", len(instances))
	for _, i := range instances {
		t.Logf("  %s:%d status=%s", i.IP, i.Port, i.Status)
	}

	// Cleanup
	if err := p.Deregister(inst); err != nil {
		t.Fatalf("deregister: %v", err)
	}
}

func TestNacos_Deregister(t *testing.T) {
	p := New(Config{
		ServerAddr: "192.168.1.2:2848",
		Username:   "nacos",
		Password:   "nacos",
		Namespace:  "public",
		Group:      "DEFAULT_GROUP",
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:   "nacos-test-dereg",
		Name: "nacos-dereg-svc",
		IP:   "127.0.0.1",
		Port: 58081,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	if err := p.Deregister(inst); err != nil {
		t.Fatalf("deregister: %v", err)
	}

	time.Sleep(500 * time.Millisecond)

	instances, err := p.Discover("nacos-dereg-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances after deregister, got %d", len(instances))
	}
}

func TestNacos_MultipleInstances(t *testing.T) {
	p := New(Config{
		ServerAddr:          "192.168.1.2:2848",
		Username:            "nacos",
		Password:            "nacos",
		Namespace:           "public",
		Group:               "DEFAULT_GROUP",
		CacheRefreshInterval: 1 * time.Second,
	})
	defer p.Close()

	instances := make([]*discovery.ServiceInstance, 3)
	for i := 0; i < 3; i++ {
		inst := &discovery.ServiceInstance{
			ID:     fmt.Sprintf("multi-%d", i),
			Name:   "nacos-multi-svc",
			IP:     "127.0.0.1",
			Port:   48080 + i,
			Status: discovery.StatusUp,
		}
		if err := p.Register(inst); err != nil {
			t.Fatalf("register %d: %v", i, err)
		}
		instances[i] = inst
	}

	found := discoverWithRetry(t, p, "nacos-multi-svc", 3, 5*time.Second)
	t.Logf("discovered %d instances", len(found))

	for _, inst := range instances {
		p.Deregister(inst)
	}
}

func TestNacos_Watch(t *testing.T) {
	p := New(Config{
		ServerAddr:          "192.168.1.2:2848",
		Username:            "nacos",
		Password:            "nacos",
		Namespace:           "public",
		Group:               "DEFAULT_GROUP",
		CacheRefreshInterval: 1 * time.Second,
	})
	defer p.Close()

	ch, err := p.Watch("nacos-watch-svc")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	inst := &discovery.ServiceInstance{
		ID:   "nacos-watch-1",
		Name: "nacos-watch-svc",
		IP:   "127.0.0.1",
		Port: 58082,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	// Wait for refresh loop to pick up and push to watcher
	select {
	case instances := <-ch:
		t.Logf("watch got %d instances", len(instances))
	case <-time.After(10 * time.Second):
		t.Fatal("watch timeout")
	}
}

func TestNacos_Heartbeat(t *testing.T) {
	p := New(Config{
		ServerAddr:        "192.168.1.2:2848",
		Username:          "nacos",
		Password:          "nacos",
		Namespace:         "public",
		Group:             "DEFAULT_GROUP",
		HeartbeatInterval: 2 * time.Second,
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:     "hb-1",
		Name:   "nacos-hb-svc",
		IP:     "127.0.0.1",
		Port:   58083,
		Status: discovery.StatusUp,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	// Wait for several heartbeat cycles
	time.Sleep(5 * time.Second)

	instances, err := p.Discover("nacos-hb-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) == 0 {
		t.Fatal("instance disappeared: heartbeat stopped working")
	}
	t.Logf("heartbeat verified: instance still alive after %v", 5*time.Second)
}

func TestNacos_CloseStopsGoroutines(t *testing.T) {
	p := New(Config{
		ServerAddr:        "192.168.1.2:2848",
		Username:          "nacos",
		Password:          "nacos",
		Namespace:         "public",
		Group:             "DEFAULT_GROUP",
		HeartbeatInterval: 500 * time.Millisecond,
	})

	inst := &discovery.ServiceInstance{
		ID:     "close-test-1",
		Name:   "nacos-close-svc",
		IP:     "127.0.0.1",
		Port:   58084,
		Status: discovery.StatusUp,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	ch, err := p.Watch("nacos-close-svc")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	// Close should stop all background goroutines
	p.Close()

	// Watch channel should close after provider shutdown
	select {
	case _, ok := <-ch:
		if ok {
			t.Error("expected watch channel to close after provider Close")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("watch channel not closed after provider Close")
	}

	t.Log("Close stopped all goroutines")
}

func TestNacos_ConcurrentRegister(t *testing.T) {
	p := New(Config{
		ServerAddr: "192.168.1.2:2848",
		Username:   "nacos",
		Password:   "nacos",
		Namespace:  "public",
		Group:      "DEFAULT_GROUP",
	})
	defer p.Close()

	var wg sync.WaitGroup
	n := 5
	instances := make([]*discovery.ServiceInstance, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			inst := &discovery.ServiceInstance{
				ID:     fmt.Sprintf("concurrent-%d", idx),
				Name:   "nacos-concurrent-svc",
				IP:     "127.0.0.1",
				Port:   58090 + idx,
				Status: discovery.StatusUp,
			}
			if err := p.Register(inst); err != nil {
				t.Errorf("register %d: %v", idx, err)
				return
			}
			instances[idx] = inst
		}(i)
	}
	wg.Wait()

	found := discoverWithRetry(t, p, "nacos-concurrent-svc", n, 5*time.Second)
	t.Logf("concurrent register: %d instances", len(found))

	for _, inst := range instances {
		if inst != nil {
			p.Deregister(inst)
		}
	}
}

// discoverWithRetry polls Discover until at least minInstances are found or timeout.
func discoverWithRetry(t *testing.T, p *Provider, svc string, minInstances int, timeout time.Duration) []*discovery.ServiceInstance {
	t.Helper()
	deadline := time.After(timeout)
	tick := time.NewTicker(300 * time.Millisecond)
	defer tick.Stop()

	for {
		instances, err := p.Discover(svc)
		if err == nil && len(instances) >= minInstances {
			return instances
		}
		select {
		case <-deadline:
			t.Fatalf("discoverWithRetry %q: expected >=%d instances, got %d after %v", svc, minInstances, len(instances), timeout)
			return nil
		case <-tick.C:
		}
	}
}
