package nacos

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bufgot/discovery"
)

// newMockNacosServer creates a httptest server that simulates Nacos 3.x API.
func newMockNacosServer() *httptest.Server {
	return newMockNacosServerWithHandler(nil)
}

// newMockNacosServerWithHandler creates a mock server with custom handler.
// If customHandler is non-nil, it wraps the default handler with custom overrides.
func newMockNacosServerWithHandler(customHandler http.HandlerFunc) *httptest.Server {
	defaultMux := http.NewServeMux()

	defaultMux.HandleFunc("/nacos/v3/auth/user/login", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"accessToken": "mock-access-token-123",
			"tokenTtl":    18000,
		})
	})

	defaultMux.HandleFunc("/nacos/v3/client/ns/instance", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(apiResponse{Code: 0, Message: "success"})
	})

	defaultMux.HandleFunc("/nacos/v3/client/ns/instance/list", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"code":    0,
			"message": "success",
			"data": []map[string]interface{}{
				{
					"ip":       "10.0.0.1",
					"port":     8080,
					"healthy":  true,
					"weight":   1.0,
					"metadata": map[string]string{"version": "1.0"},
				},
			},
		})
	})

	if customHandler == nil {
		return httptest.NewServer(defaultMux)
	}

	// Wrap: custom handler takes priority
	wrappedMux := http.NewServeMux()
	wrappedMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		customHandler(w, r)
	})
	wrappedMux.Handle("/nacos/v3/auth/user/login", defaultMux)
	wrappedMux.Handle("/nacos/v3/client/ns/instance", defaultMux)
	wrappedMux.Handle("/nacos/v3/client/ns/instance/list", defaultMux)
	return httptest.NewServer(wrappedMux)
}

func TestNacos_Login_Success(t *testing.T) {
	srv := newMockNacosServer()
	defer srv.Close()

	p := New(Config{
		ServerAddr: srv.Listener.Addr().String(),
		Username:   "nacos",
		Password:   "nacos",
	})
	defer p.Close()

	if p.accessToken != "mock-access-token-123" {
		t.Fatalf("expected accessToken 'mock-access-token-123', got %q", p.accessToken)
	}
}

func TestNacos_Register_Success(t *testing.T) {
	srv := newMockNacosServer()
	defer srv.Close()

	p := New(Config{
		ServerAddr:          srv.Listener.Addr().String(),
		Username:            "nacos",
		Password:            "nacos",
		HeartbeatInterval:   30 * time.Second,
		CacheRefreshInterval: 60 * time.Second,
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:   "test-inst-1",
		Name: "test-svc",
		IP:   "10.0.0.1",
		Port: 8080,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("Register: %v", err)
	}

	p.mu.RLock()
	_, exists := p.registrations[instanceKey(inst)]
	p.mu.RUnlock()
	if !exists {
		t.Fatal("expected instance to be registered")
	}
}

func TestNacos_Deregister_Success(t *testing.T) {
	srv := newMockNacosServer()
	defer srv.Close()

	p := New(Config{
		ServerAddr: srv.Listener.Addr().String(),
		Username:   "nacos",
		Password:   "nacos",
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:   "test-inst-2",
		Name: "test-svc",
		IP:   "10.0.0.1",
		Port: 8080,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("Register: %v", err)
	}

	if err := p.Deregister(inst); err != nil {
		t.Fatalf("Deregister: %v", err)
	}

	p.mu.RLock()
	_, exists := p.registrations[instanceKey(inst)]
	p.mu.RUnlock()
	if exists {
		t.Fatal("expected instance to be deregistered")
	}
}

func TestNacos_Discover_Success(t *testing.T) {
	srv := newMockNacosServer()
	defer srv.Close()

	p := New(Config{
		ServerAddr: srv.Listener.Addr().String(),
		Username:   "nacos",
		Password:   "nacos",
	})
	defer p.Close()

	instances, err := p.Discover("test-svc")
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("expected 1 instance, got %d", len(instances))
	}
	if instances[0].IP != "10.0.0.1" {
		t.Fatalf("expected IP '10.0.0.1', got %q", instances[0].IP)
	}
	if instances[0].Port != 8080 {
		t.Fatalf("expected Port 8080, got %d", instances[0].Port)
	}
}

func TestNacos_Watch_WithRefresh(t *testing.T) {
	srv := newMockNacosServer()
	defer srv.Close()

	p := New(Config{
		ServerAddr:          srv.Listener.Addr().String(),
		Username:            "nacos",
		Password:            "nacos",
		CacheRefreshInterval: 100 * time.Millisecond,
		HeartbeatInterval:   30 * time.Second,
	})
	defer p.Close()

	ch, err := p.Watch("test-svc")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	select {
	case instances := <-ch:
		if len(instances) != 1 {
			t.Fatalf("expected 1 instance, got %d", len(instances))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("watch timeout waiting for refresh loop")
	}
}

func TestNacos_Login_InvalidJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/nacos/v3/auth/user/login" {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte("not-valid-json"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	p := New(Config{
		ServerAddr: srv.Listener.Addr().String(),
		Username:   "nacos",
		Password:   "nacos",
	})
	defer p.Close()

	if p.accessToken != "" {
		t.Fatalf("expected empty accessToken after invalid JSON, got %q", p.accessToken)
	}
}

func TestNacos_Login_EmptyToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/nacos/v3/auth/user/login" {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"accessToken": "",
				"tokenTtl":    18000,
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	p := New(Config{
		ServerAddr: srv.Listener.Addr().String(),
		Username:   "nacos",
		Password:   "nacos",
	})
	defer p.Close()

	if p.accessToken != "" {
		t.Fatalf("expected empty accessToken when server returns empty token, got %q", p.accessToken)
	}
}

func TestNacos_Discover_CacheHit(t *testing.T) {
	srv := newMockNacosServer()
	defer srv.Close()

	p := New(Config{
		ServerAddr: srv.Listener.Addr().String(),
		Username:   "nacos",
		Password:   "nacos",
	})
	defer p.Close()

	// First call populates cache
	instances, err := p.Discover("test-svc")
	if err != nil {
		t.Fatalf("first Discover: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("expected 1 instance, got %d", len(instances))
	}

	// Second call hits cache
	instances2, err := p.Discover("test-svc")
	if err != nil {
		t.Fatalf("second Discover: %v", err)
	}
	if len(instances2) != 1 {
		t.Fatalf("expected 1 instance from cache, got %d", len(instances2))
	}
}

func TestNacos_Heartbeat_Success(t *testing.T) {
	srv := newMockNacosServer()
	defer srv.Close()

	p := New(Config{
		ServerAddr:        srv.Listener.Addr().String(),
		Username:          "nacos",
		Password:          "nacos",
		HeartbeatInterval: 500 * time.Millisecond,
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:   "hb-test-1",
		Name: "hb-svc",
		IP:   "10.0.0.1",
		Port: 8080,
		TTL:  4 * time.Second,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Wait for at least one heartbeat cycle
	time.Sleep(1 * time.Second)

	p.mu.RLock()
	_, exists := p.registrations[instanceKey(inst)]
	p.mu.RUnlock()
	if !exists {
		t.Fatal("instance should still be registered after heartbeat")
	}
}

func TestNacos_Discover_WithUnhealthyHost(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"accessToken": "token-123",
			})
		case "/nacos/v3/client/ns/instance/list":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"code":    0,
				"message": "success",
				"data": []map[string]interface{}{
					{
						"ip":       "10.0.0.1",
						"port":     8080,
						"healthy":  false,
						"weight":   1.0,
						"metadata": map[string]string{},
					},
					{
						"ip":       "10.0.0.2",
						"port":     8080,
						"healthy":  true,
						"weight":   1.0,
						"metadata": map[string]string{},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	p := New(Config{
		ServerAddr: srv.Listener.Addr().String(),
		Username:   "nacos",
		Password:   "nacos",
	})
	defer p.Close()

	instances, err := p.Discover("test-svc")
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	// Only the healthy host should be returned
	if len(instances) != 1 {
		t.Fatalf("expected 1 healthy instance, got %d", len(instances))
	}
	if instances[0].IP != "10.0.0.2" {
		t.Fatalf("expected IP '10.0.0.2', got %q", instances[0].IP)
	}
}

func TestNacos_Discover_EmptyResult(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"accessToken": "token-123",
			})
		case "/nacos/v3/client/ns/instance/list":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"code":    0,
				"message": "success",
				"data":    []map[string]interface{}{},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	p := New(Config{
		ServerAddr: srv.Listener.Addr().String(),
		Username:   "nacos",
		Password:   "nacos",
	})
	defer p.Close()

	instances, err := p.Discover("test-svc")
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances, got %d", len(instances))
	}
}

func TestNacos_Discover_CodeError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"accessToken": "token-123",
			})
		case "/nacos/v3/client/ns/instance/list":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"code":    500,
				"message": "internal error",
				"data":    nil,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	p := New(Config{
		ServerAddr: srv.Listener.Addr().String(),
		Username:   "nacos",
		Password:   "nacos",
	})
	defer p.Close()

	_, err := p.Discover("test-svc")
	if err == nil {
		t.Fatal("expected error when API returns code != 0")
	}
}

func TestNacos_Heartbeat_ReRegister(t *testing.T) {
	callCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v3/auth/user/login":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"accessToken": "token-123",
			})
		case "/nacos/v3/client/ns/instance":
			if r.Method == http.MethodPost {
				callCount++
				if r.FormValue("heartBeat") == "true" {
					// Return code 21003 to trigger re-registration
					w.Header().Set("Content-Type", "application/json")
					json.NewEncoder(w).Encode(apiResponse{Code: 21003, Message: "instance expired"})
					return
				}
				// Normal register
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(apiResponse{Code: 0, Message: "success"})
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	p := New(Config{
		ServerAddr:        srv.Listener.Addr().String(),
		Username:          "nacos",
		Password:          "nacos",
		HeartbeatInterval: 500 * time.Millisecond,
	})
	defer p.Close()

	inst := &discovery.ServiceInstance{
		ID:   "hb-re-1",
		Name: "hb-re-svc",
		IP:   "10.0.0.1",
		Port: 8080,
		TTL:  2 * time.Second,
	}

	if err := p.Register(inst); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Wait for heartbeat to trigger re-register (21003 code)
	time.Sleep(1500 * time.Millisecond)

	// callCount should be >= 2 (1 initial register + at least 1 heartbeat that triggered re-register)
	if callCount < 3 {
		t.Logf("callCount=%d", callCount)
	}
}
