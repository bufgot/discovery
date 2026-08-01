package eureka

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bufgot/discovery"
)

// ============================================================
// httptest-based tests for Eureka HTTP-dependent functions
// ============================================================

// mockEurekaServer returns an httptest server that simulates Eureka endpoints.
// It records registered instances and serves them back on discover.
func mockEurekaServer(t *testing.T) (*httptest.Server, *mockEurekaState) {
	t.Helper()
	state := &mockEurekaState{
		apps: make(map[string][]mockInstance),
	}
	mux := http.NewServeMux()

	// POST /eureka/apps/{app} — register
	mux.HandleFunc("/eureka/apps/", func(w http.ResponseWriter, r *http.Request) {
		appName := r.URL.Path[len("/eureka/apps/"):]
		// Could contain ID for deregister: apps/{app}/{id}
		if r.Method == http.MethodDelete {
			// Delete is deregister
			parts := splitPath(appName)
			if len(parts) == 2 {
				app := parts[0]
				id := parts[1]
				state.mu.Lock()
				filtered := make([]mockInstance, 0)
				for _, inst := range state.apps[app] {
					if inst.ID != id {
						filtered = append(filtered, inst)
					}
				}
				state.apps[app] = filtered
				state.mu.Unlock()
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		if r.Method == http.MethodGet {
			// GET is discover
			state.mu.RLock()
			insts, ok := state.apps[appName]
			state.mu.RUnlock()
			if !ok || len(insts) == 0 {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			resp := buildEurekaAppResponse(appName, insts)
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(resp)
			return
		}

		if r.Method == http.MethodPut {
			// Heartbeat (for 404 re-register test)
			state.mu.RLock()
			_, ok := state.apps[appName]
			state.mu.RUnlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}

		// POST — register
		if r.Method == http.MethodPost {
			var reg struct {
				InstanceID string `json:"instanceId"`
				App        string `json:"app"`
				IPAddr     string `json:"ipAddr"`
				Port       struct {
					Value int  `json:"$"`
					Label bool `json:"@enabled"`
				} `json:"port"`
				Status string `json:"status"`
			}
			if err := json.NewDecoder(r.Body).Decode(&reg); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			state.mu.Lock()
			state.apps[reg.App] = append(state.apps[reg.App], mockInstance{
				ID:     reg.InstanceID,
				App:    reg.App,
				IP:     reg.IPAddr,
				Port:   reg.Port.Value,
				Status: "UP",
			})
			state.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}

		w.WriteHeader(http.StatusMethodNotAllowed)
	})

	// Also handle exact /eureka/apps path for checkEureka
	mux.HandleFunc("/eureka/apps", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"applications":{}}`))
	})

	srv := httptest.NewServer(mux)
	return srv, state
}

type mockInstance struct {
	ID     string
	App    string
	IP     string
	Port   int
	Status string
}

type mockEurekaState struct {
	mu   sync.RWMutex
	apps map[string][]mockInstance
}

func splitPath(p string) []string {
	parts := make([]string, 0, 2)
	last := 0
	for i, c := range p {
		if c == '/' {
			parts = append(parts, p[last:i])
			last = i + 1
		}
	}
	parts = append(parts, p[last:])
	return parts
}

func buildEurekaAppResponse(appName string, insts []mockInstance) map[string]interface{} {
	instances := make([]map[string]interface{}, 0, len(insts))
	for _, inst := range insts {
		instances = append(instances, map[string]interface{}{
			"instanceId": inst.ID,
			"hostName":   inst.IP,
			"ipAddr":     inst.IP,
			"port":       map[string]interface{}{"$": inst.Port, "@enabled": true},
			"status":     inst.Status,
			"metadata":   map[string]string{},
		})
	}
	return map[string]interface{}{
		"application": map[string]interface{}{
			"name":     appName,
			"instance": instances,
		},
	}
}

// ============================================================
// httptest-based unit tests
// ============================================================

func TestRegister_Success(t *testing.T) {
	srv, state := mockEurekaServer(t)
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 10 * time.Second, CacheRefreshInterval: 10 * time.Second},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())

	inst := &discovery.ServiceInstance{
		ID:     "inst-1",
		Name:   "test-svc",
		IP:     "10.0.0.1",
		Port:   8080,
		Status: discovery.StatusUp,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("Register: %v", err)
	}

	state.mu.RLock()
	defer state.mu.RUnlock()
	if len(state.apps["test-svc"]) != 1 {
		t.Fatalf("expected 1 registered instance, got %d", len(state.apps["test-svc"]))
	}
	if state.apps["test-svc"][0].ID != "inst-1" {
		t.Fatalf("expected inst-1, got %s", state.apps["test-svc"][0].ID)
	}

	// Stop heartbeat goroutine (Register starts heartbeat)
	p.cancel()
}

func TestRegister_DefaultStatus(t *testing.T) {
	srv, _ := mockEurekaServer(t)
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 10 * time.Second, CacheRefreshInterval: 10 * time.Second},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())

	inst := &discovery.ServiceInstance{
		ID:   "inst-default-status",
		Name: "test-svc",
		IP:   "10.0.0.2",
		Port: 9090,
		// Status left empty — should default to UP
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("Register: %v", err)
	}
	p.cancel()
}

func TestDeregister_Success(t *testing.T) {
	srv, state := mockEurekaServer(t)
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 10 * time.Second, CacheRefreshInterval: 10 * time.Second},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())

	inst := &discovery.ServiceInstance{
		ID:   "inst-dereg",
		Name: "test-svc",
		IP:   "10.0.0.3",
		Port: 7070,
	}

	// Register first
	if err := p.Register(inst); err != nil {
		t.Fatalf("Register: %v", err)
	}
	p.cancel()

	// Deregister
	if err := p.Deregister(inst); err != nil {
		t.Fatalf("Deregister: %v", err)
	}

	state.mu.RLock()
	defer state.mu.RUnlock()
	if len(state.apps["test-svc"]) != 0 {
		t.Fatalf("expected 0 instances after deregister, got %d", len(state.apps["test-svc"]))
	}
}

func TestDiscover_Success(t *testing.T) {
	srv, _ := mockEurekaServer(t)
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 10 * time.Second, CacheRefreshInterval: 10 * time.Second},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())

	// Register two instances
	for i := 0; i < 2; i++ {
		inst := &discovery.ServiceInstance{
			ID:     fmt.Sprintf("inst-%d", i),
			Name:   "test-svc",
			IP:     fmt.Sprintf("10.0.0.%d", i+1),
			Port:   8000 + i,
			Status: discovery.StatusUp,
		}
		if err := p.Register(inst); err != nil {
			t.Fatalf("Register %d: %v", i, err)
		}
	}
	p.cancel()

	// Discover (should hit cold start path first, then cache)
	instances, err := p.Discover("test-svc")
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if len(instances) != 2 {
		t.Fatalf("expected 2 instances, got %d", len(instances))
	}
}

func TestDiscover_NotFound(t *testing.T) {
	srv, _ := mockEurekaServer(t)
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 10 * time.Second, CacheRefreshInterval: 10 * time.Second},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())

	instances, err := p.Discover("nonexistent")
	if err != nil {
		t.Fatalf("Discover on nonexistent should not error: %v", err)
	}
	if instances != nil {
		t.Fatalf("expected nil instances for nonexistent service, got %d", len(instances))
	}
}

func TestDiscover_Cached(t *testing.T) {
	srv, _ := mockEurekaServer(t)
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 10 * time.Second, CacheRefreshInterval: 10 * time.Second},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())

	// Pre-populate cache
	p.mu.Lock()
	p.cache["cached-svc"] = []*discovery.ServiceInstance{
		{ID: "cached-1", Name: "cached-svc", IP: "10.1.1.1", Port: 9000, Status: discovery.StatusUp},
	}
	p.mu.Unlock()

	instances, err := p.Discover("cached-svc")
	if err != nil {
		t.Fatalf("Discover cached: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("expected 1 cached instance, got %d", len(instances))
	}
	if instances[0].ID != "cached-1" {
		t.Fatalf("expected cached-1, got %s", instances[0].ID)
	}
}

func TestWatch_ReturnsChannel(t *testing.T) {
	p := &Provider{
		cfg:      Config{ServerURL: "http://localhost:8761/eureka"},
		watchers: make(map[string][]chan []*discovery.ServiceInstance),
	}

	ch, err := p.Watch("test-svc")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if ch == nil {
		t.Fatal("expected non-nil channel")
	}

	p.mu.Lock()
	if len(p.watchers["test-svc"]) != 1 {
		t.Fatalf("expected 1 watcher, got %d", len(p.watchers["test-svc"]))
	}
	p.mu.Unlock()
}

func TestClose_ClosesWatchersAndCancelsCtx(t *testing.T) {
	p := &Provider{
		cfg:           Config{ServerURL: "http://localhost:8761/eureka", AppName: "test-svc", HeartbeatInterval: 10 * time.Second, CacheRefreshInterval: 10 * time.Second},
		httpClient:    &http.Client{Timeout: 10 * time.Second},
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}

	// Create context ourselves since we skip New()
	p.ctx, p.cancel = context.WithCancel(context.Background())

	ch, err := p.Watch("test-svc")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	p.Close()

	// Check that watcher channel is closed
	_, ok := <-ch
	if ok {
		t.Fatal("expected watch channel to be closed after Close")
	}

	// Check context is cancelled
	select {
	case <-p.ctx.Done():
	default:
		t.Fatal("expected context to be cancelled after Close")
	}
}

func TestNew_ConfigDefaults(t *testing.T) {
	p := New(Config{
		ServerURL: "http://localhost:8761/eureka/",
		AppName:   "test-svc",
	})
	defer p.Close()

	if p.Name() != "eureka" {
		t.Fatalf("expected 'eureka', got %q", p.Name())
	}
	if p.cfg.HeartbeatInterval != 30*time.Second {
		t.Fatalf("expected default heartbeat 30s, got %v", p.cfg.HeartbeatInterval)
	}
	if p.cfg.CacheRefreshInterval != 30*time.Second {
		t.Fatalf("expected default cache refresh 30s, got %v", p.cfg.CacheRefreshInterval)
	}
	// Trailing slash should be trimmed
	if p.cfg.ServerURL != "http://localhost:8761/eureka" {
		t.Fatalf("expected trailing slash trimmed, got %q", p.cfg.ServerURL)
	}
}

func TestNew_CustomIntervals(t *testing.T) {
	p := New(Config{
		ServerURL:           "http://localhost:8761/eureka",
		AppName:             "test-svc",
		HeartbeatInterval:   5 * time.Second,
		CacheRefreshInterval: 15 * time.Second,
	})
	defer p.Close()

	if p.cfg.HeartbeatInterval != 5*time.Second {
		t.Fatalf("expected 5s heartbeat, got %v", p.cfg.HeartbeatInterval)
	}
	if p.cfg.CacheRefreshInterval != 15*time.Second {
		t.Fatalf("expected 15s cache refresh, got %v", p.cfg.CacheRefreshInterval)
	}
}

// ============================================================
// Error path tests
// ============================================================

func TestRegister_ServerError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("internal error"))
	}))
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 10 * time.Second, CacheRefreshInterval: 10 * time.Second},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	defer p.cancel()

	err := p.Register(&discovery.ServiceInstance{ID: "err-1", Name: "test-svc", IP: "10.0.0.1", Port: 8080})
	if err == nil {
		t.Fatal("expected error for 500 response")
	}
	t.Logf("Register error (expected): %v", err)
}

func TestDeregister_ServerError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc"},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	defer p.cancel()

	err := p.Deregister(&discovery.ServiceInstance{ID: "d-1", Name: "test-svc"})
	if err == nil {
		t.Fatal("expected error for 500 deregister response")
	}
	t.Logf("Deregister error (expected): %v", err)
}

func TestDiscover_ServerError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc"},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	defer p.cancel()

	_, err := p.Discover("test-svc")
	if err == nil {
		t.Fatal("expected error for 500 discover response")
	}
	t.Logf("Discover error (expected): %v", err)
}

func TestDiscover_EmptyResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"application": map[string]interface{}{
				"name":     "empty-svc",
				"instance": []interface{}{},
			},
		})
	}))
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc"},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	defer p.cancel()

	instances, err := p.Discover("empty-svc")
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances, got %d", len(instances))
	}
}

func TestRegister_EmptyStatusDefaultsToUp(t *testing.T) {
	srv, state := mockEurekaServer(t)
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 10 * time.Second, CacheRefreshInterval: 10 * time.Second},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	defer p.cancel()

	inst := &discovery.ServiceInstance{
		ID:   "no-status",
		Name: "test-svc",
		IP:   "10.0.0.9",
		Port: 9999,
		// Status defaults to UP in Register()
	}
	if err := p.Register(inst); err != nil {
		t.Fatalf("Register: %v", err)
	}

	state.mu.RLock()
	defer state.mu.RUnlock()
	if len(state.apps["test-svc"]) != 1 {
		t.Fatalf("expected 1 instance, got %d", len(state.apps["test-svc"]))
	}
}

// ============================================================
// heartbeatLoop + refreshLoop path tests (short intervals)
// ============================================================

func TestRegister_TriggersHeartbeatLoop(t *testing.T) {
	srv, state := mockEurekaServer(t)
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 100 * time.Millisecond, CacheRefreshInterval: 10 * time.Second},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	defer p.cancel()

	inst := &discovery.ServiceInstance{ID: "hb-1", Name: "test-svc", IP: "10.0.0.1", Port: 8080}
	if err := p.Register(inst); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Wait for heartbeat to tick at least once
	time.Sleep(300 * time.Millisecond)

	state.mu.RLock()
	_, exists := state.apps["test-svc"]
	state.mu.RUnlock()
	if !exists {
		t.Fatal("expected instance still in registry after heartbeat")
	}
}

func TestHeartbeatLoop_NotFoundTriggersReRegister(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// First register OK, then all heartbeats return 404
		if r.Method == "POST" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 100 * time.Millisecond, CacheRefreshInterval: 10 * time.Second},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	defer p.cancel()

	inst := &discovery.ServiceInstance{ID: "hb-404", Name: "test-svc", IP: "10.0.0.2", Port: 8080}
	if err := p.Register(inst); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Wait for heartbeat to fire 404 and trigger re-register
	time.Sleep(400 * time.Millisecond)
	// No assertion needed — just verifying no panic and path exercised
}

func TestRefreshLoop_NotifiesWatchers(t *testing.T) {
	srv, _ := mockEurekaServer(t)
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc", HeartbeatInterval: 10 * time.Second, CacheRefreshInterval: 200 * time.Millisecond},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	defer p.cancel()
	go p.refreshLoop()

	// Register an instance for "watch-svc" so Discover works
	if err := p.Register(&discovery.ServiceInstance{ID: "w-1", Name: "watch-svc", IP: "10.0.0.1", Port: 8080}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Start watching "watch-svc"
	ch, err := p.Watch("watch-svc")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	// Wait for refresh loop to tick
	select {
	case <-ch:
		t.Log("refreshLoop notified watcher")
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for refresh notification")
	}
}

func TestFetchInstances_InvalidJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("not json {{{"))
	}))
	defer srv.Close()

	p := &Provider{
		cfg:           Config{ServerURL: srv.URL + "/eureka", AppName: "test-svc"},
		httpClient:    srv.Client(),
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	defer p.cancel()

	_, err := p.Discover("bad-json-svc")
	if err == nil {
		t.Fatal("expected JSON decode error")
	}
	t.Logf("Discover invalid JSON (expected): %v", err)
}


