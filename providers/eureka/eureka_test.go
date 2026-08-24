package eureka

import (
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/bufgot/discovery"
)

const eurekaURL = "http://localhost:8761/eureka"

// checkEureka returns true if Eureka server is reachable.
func checkEureka() bool {
	client := &http.Client{Timeout: 1 * time.Second}
	resp, err := client.Get(eurekaURL + "/apps")
	if err != nil {
		return false
	}
	resp.Body.Close()
	return true
}

// containsID reports whether the given instance id is present in the list.
func containsID(instances []*discovery.ServiceInstance, id string) bool {
	for _, in := range instances {
		if in.ID == id {
			return true
		}
	}
	return false
}

// waitFor polls cond until it returns true or the timeout elapses.
// A real Eureka server serves reads from a read-only cache refreshed every
// ~30s, so visibility after register/deregister is not immediate.
func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("timeout waiting for %s", desc)
}

func TestEureka_RegisterDiscover(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	app := fmt.Sprintf("eureka-test-svc-%d", time.Now().UnixNano())
	p := New(Config{
		ServerURL:           eurekaURL,
		AppName:             app,
		HeartbeatInterval:   5 * time.Second,
		CacheRefreshInterval: 3 * time.Second,
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:     fmt.Sprintf("eureka-test-1-%d", time.Now().UnixNano()),
		Name:   app,
		IP:     "127.0.0.1",
		Port:   88080,
		Status: discovery.StatusUp,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	waitFor(t, 45*time.Second, "instance visible on Eureka", func() bool {
		instances, err := p.Discover(app)
		return err == nil && containsID(instances, inst.ID)
	})
	t.Log("instance visible on Eureka after register")

	// Cleanup
	if err := p.Deregister(inst); err != nil {
		t.Fatalf("deregister: %v", err)
	}
}

func TestEureka_Deregister(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	app := fmt.Sprintf("eureka-dereg-svc-%d", time.Now().UnixNano())
	p := New(Config{
		ServerURL: eurekaURL,
		AppName:   app,
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:     fmt.Sprintf("eureka-dereg-1-%d", time.Now().UnixNano()),
		Name:   app,
		IP:     "127.0.0.1",
		Port:   98080,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	if err := p.Deregister(inst); err != nil {
		t.Fatalf("deregister: %v", err)
	}

	waitFor(t, 45*time.Second, "instance removed from Eureka", func() bool {
		instances, err := p.Discover(app)
		return err == nil && !containsID(instances, inst.ID)
	})
	t.Log("instance removed from Eureka after deregister")
}

func TestEureka_MultipleInstances(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	app := fmt.Sprintf("eureka-multi-svc-%d", time.Now().UnixNano())
	p := New(Config{
		ServerURL:           eurekaURL,
		AppName:             app,
		CacheRefreshInterval: 1 * time.Second,
	})
	defer p.Close()

	ts := time.Now().UnixNano()
	instances := make([]*discovery.ServiceInstance, 3)
	for i := 0; i < 3; i++ {
		inst := &discovery.ServiceInstance{
			ID:     fmt.Sprintf("multi-%d-%d", i, ts),
			Name:   app,
			IP:     "127.0.0.1",
			Port:   108080 + i,
			Status: discovery.StatusUp,
		}
		if err := p.Register(inst); err != nil {
			t.Fatalf("register %d: %v", i, err)
		}
		instances[i] = inst
	}

	waitFor(t, 45*time.Second, "3 instances visible on Eureka", func() bool {
		found, err := p.Discover(app)
		return err == nil && len(found) >= 3
	})
	t.Log("3 instances visible on Eureka")

	// Cleanup all
	for _, inst := range instances {
		p.Deregister(inst)
	}
}

func TestEureka_Watch(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	app := fmt.Sprintf("eureka-watch-svc-%d", time.Now().UnixNano())
	p := New(Config{
		ServerURL:           eurekaURL,
		AppName:             app,
		CacheRefreshInterval: 1 * time.Second,
	})
	defer p.Close()

	ch, err := p.Watch(app)
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	inst := &discovery.ServiceInstance{
		ID:     fmt.Sprintf("eureka-watch-1-%d", time.Now().UnixNano()),
		Name:   app,
		IP:     "127.0.0.1",
		Port:   118080,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	// A real Eureka server serves reads from a read-only cache refreshed every
	// ~30s, so the watcher may only fire after the cache catches up.
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case instances := <-ch:
			if len(instances) > 0 {
				t.Logf("watch got %d instances", len(instances))
				return
			}
		case <-time.After(2 * time.Second):
		}
	}
	t.Fatal("watch timeout")
}

func TestEureka_Heartbeat(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	app := fmt.Sprintf("eureka-hb-svc-%d", time.Now().UnixNano())
	p := New(Config{
		ServerURL:         eurekaURL,
		AppName:           app,
		HeartbeatInterval: 2 * time.Second,
	})
	defer p.Close()

	ts := time.Now().UnixNano()
	inst := &discovery.ServiceInstance{
		ID:     fmt.Sprintf("hb-1-%d", ts),
		Name:   app,
		IP:     "127.0.0.1",
		Port:   128080,
		Status: discovery.StatusUp,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	// Wait for the instance to become visible (Eureka read-cache lag).
	waitFor(t, 45*time.Second, "instance visible", func() bool {
		instances, err := p.Discover(app)
		return err == nil && containsID(instances, inst.ID)
	})
	t.Log("instance visible after register")

	// Let several heartbeat cycles elapse; the instance must stay alive.
	time.Sleep(4 * time.Second)
	waitFor(t, 45*time.Second, "instance alive after heartbeats", func() bool {
		instances, err := p.Discover(app)
		return err == nil && containsID(instances, inst.ID)
	})
	t.Logf("heartbeat verified: instance still alive after %v", 4*time.Second)
}

func TestEureka_CloseStopsGoroutines(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	p := New(Config{
		ServerURL:         eurekaURL,
		AppName:           "eureka-close-svc",
		HeartbeatInterval: 500 * time.Millisecond,
	})

	inst := &discovery.ServiceInstance{
		ID:     "close-test-1",
		Name:   "eureka-close-svc",
		IP:     "127.0.0.1",
		Port:   138080,
		Status: discovery.StatusUp,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	ch, err := p.Watch("eureka-close-svc")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	// Deregister first so the real Eureka server is left clean.
	if err := p.Deregister(inst); err != nil {
		t.Fatalf("deregister: %v", err)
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

func TestEureka_ConcurrentRegister(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	app := fmt.Sprintf("eureka-concurrent-svc-%d", time.Now().UnixNano())
	p := New(Config{
		ServerURL: eurekaURL,
		AppName:   app,
	})
	defer p.Close()

	ts := time.Now().UnixNano()
	var wg sync.WaitGroup
	n := 5
	instances := make([]*discovery.ServiceInstance, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			inst := &discovery.ServiceInstance{
				ID:     fmt.Sprintf("concurrent-%d-%d", idx, ts),
				Name:   app,
				IP:     "127.0.0.1",
				Port:   148080 + idx,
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

	waitFor(t, 45*time.Second, "5 instances visible on Eureka", func() bool {
		found, err := p.Discover(app)
		return err == nil && len(found) >= n
	})
	t.Logf("concurrent register: %d instances visible on Eureka", n)

	for _, inst := range instances {
		if inst != nil {
			p.Deregister(inst)
		}
	}
}
