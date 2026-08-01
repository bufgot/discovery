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

func TestEureka_RegisterDiscover(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	p := New(Config{
		ServerURL:           eurekaURL,
		AppName:             "eureka-test-svc",
		HeartbeatInterval:   5 * time.Second,
		CacheRefreshInterval: 3 * time.Second,
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:     fmt.Sprintf("eureka-test-1-%d", time.Now().UnixNano()),
		Name:   "eureka-test-svc",
		IP:     "127.0.0.1",
		Port:   88080,
		Status: discovery.StatusUp,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	time.Sleep(500 * time.Millisecond)

	instances, err := p.Discover("eureka-test-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) == 0 {
		t.Fatal("expected at least 1 instance")
	}
	t.Logf("discovered %d instances", len(instances))
	for _, i := range instances {
		t.Logf("  %s:%d status=%s", i.IP, i.Port, i.Status)
	}

	// Cleanup
	if err := p.Deregister(inst); err != nil {
		t.Fatalf("deregister: %v", err)
	}
}

func TestEureka_Deregister(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	p := New(Config{
		ServerURL: eurekaURL,
		AppName:   "eureka-dereg-svc",
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:     fmt.Sprintf("eureka-dereg-1-%d", time.Now().UnixNano()),
		Name:   "eureka-dereg-svc",
		IP:     "127.0.0.1",
		Port:   98080,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}

	if err := p.Deregister(inst); err != nil {
		t.Fatalf("deregister: %v", err)
	}

	time.Sleep(500 * time.Millisecond)

	instances, err := p.Discover("eureka-dereg-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances after deregister, got %d", len(instances))
	}
}

func TestEureka_MultipleInstances(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	p := New(Config{
		ServerURL:           eurekaURL,
		AppName:             "eureka-multi-svc",
		CacheRefreshInterval: 1 * time.Second,
	})
	defer p.Close()

	ts := time.Now().UnixNano()
	instances := make([]*discovery.ServiceInstance, 3)
	for i := 0; i < 3; i++ {
		inst := &discovery.ServiceInstance{
			ID:     fmt.Sprintf("multi-%d-%d", i, ts),
			Name:   "eureka-multi-svc",
			IP:     "127.0.0.1",
			Port:   108080 + i,
			Status: discovery.StatusUp,
		}
		if err := p.Register(inst); err != nil {
			t.Fatalf("register %d: %v", i, err)
		}
		instances[i] = inst
	}

	time.Sleep(500 * time.Millisecond)

	found, err := p.Discover("eureka-multi-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(found) < 3 {
		t.Fatalf("expected >=3 instances, got %d", len(found))
	}
	t.Logf("discovered %d instances", len(found))

	// Cleanup all
	for _, inst := range instances {
		p.Deregister(inst)
	}
}

func TestEureka_Watch(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	p := New(Config{
		ServerURL:           eurekaURL,
		AppName:             "eureka-watch-svc",
		CacheRefreshInterval: 1 * time.Second,
	})
	defer p.Close()

	ch, err := p.Watch("eureka-watch-svc")
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	inst := &discovery.ServiceInstance{
		ID:     fmt.Sprintf("eureka-watch-1-%d", time.Now().UnixNano()),
		Name:   "eureka-watch-svc",
		IP:     "127.0.0.1",
		Port:   118080,
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	select {
	case instances := <-ch:
		t.Logf("watch got %d instances", len(instances))
	case <-time.After(10 * time.Second):
		t.Fatal("watch timeout")
	}
}

func TestEureka_Heartbeat(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	p := New(Config{
		ServerURL:         eurekaURL,
		AppName:           "eureka-hb-svc",
		HeartbeatInterval: 2 * time.Second,
	})
	defer p.Close()

	ts := time.Now().UnixNano()
	inst := &discovery.ServiceInstance{
		ID:     fmt.Sprintf("hb-1-%d", ts),
		Name:   "eureka-hb-svc",
		IP:     "127.0.0.1",
		Port:   128080,
		Status: discovery.StatusUp,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("register: %v", err)
	}
	defer p.Deregister(inst)

	// Wait for several heartbeat cycles
	time.Sleep(5 * time.Second)

	instances, err := p.Discover("eureka-hb-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(instances) == 0 {
		t.Fatal("instance disappeared: heartbeat stopped working")
	}
	t.Logf("heartbeat verified: instance still alive after %v", 5*time.Second)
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

	p := New(Config{
		ServerURL: eurekaURL,
		AppName:   "eureka-concurrent-svc",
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
				Name:   "eureka-concurrent-svc",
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

	time.Sleep(500 * time.Millisecond)

	found, err := p.Discover("eureka-concurrent-svc")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(found) < n {
		t.Fatalf("expected >=%d instances, got %d", n, len(found))
	}
	t.Logf("concurrent register: %d instances", len(found))

	for _, inst := range instances {
		if inst != nil {
			p.Deregister(inst)
		}
	}
}
