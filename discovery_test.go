package discovery

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// mockDiscovery implements Discovery for testing.
type mockDiscovery struct {
	name        string
	registerFn  func(*ServiceInstance) error
	deregisterFn func(*ServiceInstance) error
	discoverFn  func(string) ([]*ServiceInstance, error)
	watchFn     func(string) (<-chan []*ServiceInstance, error)
}

func (m *mockDiscovery) Name() string                                   { return m.name }
func (m *mockDiscovery) Register(inst *ServiceInstance) error           { return m.registerFn(inst) }
func (m *mockDiscovery) Deregister(inst *ServiceInstance) error         { return m.deregisterFn(inst) }
func (m *mockDiscovery) Discover(name string) ([]*ServiceInstance, error) { return m.discoverFn(name) }
func (m *mockDiscovery) Watch(name string) (<-chan []*ServiceInstance, error) { return m.watchFn(name) }

func newMockDiscovery(name string) *mockDiscovery {
	return &mockDiscovery{
		name: name,
		registerFn:   func(*ServiceInstance) error { return nil },
		deregisterFn: func(*ServiceInstance) error { return nil },
		discoverFn:   func(string) ([]*ServiceInstance, error) { return nil, nil },
		watchFn:      func(string) (<-chan []*ServiceInstance, error) { return make(chan []*ServiceInstance), nil },
	}
}

func TestNew(t *testing.T) {
	md := newMockDiscovery("test")
	app := New(md)

	if app == nil {
		t.Fatal("New returned nil")
	}
	if app.provider == nil {
		t.Fatal("provider is nil")
	}
	if app.Provider().Name() != "test" {
		t.Fatalf("expected provider name 'test', got %q", app.Provider().Name())
	}
}

func TestNewWith(t *testing.T) {
	md := newMockDiscovery("test")
	app := NewWith(md)

	if app == nil {
		t.Fatal("NewWith returned nil")
	}
	if app.Provider().Name() != "test" {
		t.Fatalf("expected provider name 'test', got %q", app.Provider().Name())
	}
}

func TestRegister(t *testing.T) {
	md := newMockDiscovery("test")
	app := New(md)

	inst := &ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	err := app.Register(inst)
	if err != nil {
		t.Fatalf("Register returned error: %v", err)
	}
}

func TestRegister_Error(t *testing.T) {
	expectedErr := errors.New("register failed")
	md := newMockDiscovery("test")
	md.registerFn = func(*ServiceInstance) error { return expectedErr }
	app := New(md)

	inst := &ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	err := app.Register(inst)
	if err != expectedErr {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
}

func TestDeregister(t *testing.T) {
	md := newMockDiscovery("test")
	app := New(md)

	inst := &ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	err := app.Deregister(inst)
	if err != nil {
		t.Fatalf("Deregister returned error: %v", err)
	}
}

func TestDeregister_Error(t *testing.T) {
	expectedErr := errors.New("deregister failed")
	md := newMockDiscovery("test")
	md.deregisterFn = func(*ServiceInstance) error { return expectedErr }
	app := New(md)

	inst := &ServiceInstance{Name: "svc", ID: "1"}
	err := app.Deregister(inst)
	if err != expectedErr {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
}

func TestDiscover(t *testing.T) {
	expected := []*ServiceInstance{
		{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080},
	}
	md := newMockDiscovery("test")
	md.discoverFn = func(string) ([]*ServiceInstance, error) { return expected, nil }
	app := New(md)

	instances, err := app.Discover("svc")
	if err != nil {
		t.Fatalf("Discover returned error: %v", err)
	}
	if len(instances) != 1 {
		t.Fatalf("expected 1 instance, got %d", len(instances))
	}
	if instances[0].ID != "1" {
		t.Fatalf("expected instance ID '1', got %q", instances[0].ID)
	}
}

func TestDiscover_Error(t *testing.T) {
	expectedErr := errors.New("discover failed")
	md := newMockDiscovery("test")
	md.discoverFn = func(string) ([]*ServiceInstance, error) { return nil, expectedErr }
	app := New(md)

	_, err := app.Discover("svc")
	if err != expectedErr {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
}

func TestWatch(t *testing.T) {
	ch := make(chan []*ServiceInstance, 1)
	md := newMockDiscovery("test")
	md.watchFn = func(string) (<-chan []*ServiceInstance, error) { return ch, nil }
	app := New(md)

	resultCh, err := app.Watch("svc")
	if err != nil {
		t.Fatalf("Watch returned error: %v", err)
	}
	if resultCh == nil {
		t.Fatal("Watch returned nil channel")
	}

	// send data through channel
	go func() { ch <- []*ServiceInstance{{ID: "1"}} }()
	select {
	case instances := <-resultCh:
		if len(instances) != 1 || instances[0].ID != "1" {
			t.Fatalf("unexpected instances: %v", instances)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for watch event")
	}

	app.Close()
}

func TestWatch_Error(t *testing.T) {
	expectedErr := errors.New("watch failed")
	md := newMockDiscovery("test")
	md.watchFn = func(string) (<-chan []*ServiceInstance, error) { return nil, expectedErr }
	app := New(md)

	_, err := app.Watch("svc")
	if err != expectedErr {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
}

func TestProvider(t *testing.T) {
	md := newMockDiscovery("test")
	app := New(md)

	p := app.Provider()
	if p == nil {
		t.Fatal("Provider returned nil")
	}
	if p.Name() != "test" {
		t.Fatalf("expected provider name 'test', got %q", p.Name())
	}
}

func TestSetProvider(t *testing.T) {
	md1 := newMockDiscovery("first")
	md2 := newMockDiscovery("second")
	app := New(md1)

	app.SetProvider(md2)
	if app.Provider().Name() != "second" {
		t.Fatalf("expected provider name 'second', got %q", app.Provider().Name())
	}
}

func TestSetProvider_Concurrent(t *testing.T) {
	md := newMockDiscovery("base")
	app := New(md)

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			app.SetProvider(newMockDiscovery("concurrent"))
		}()
	}
	wg.Wait()

	if app.Provider() == nil {
		t.Fatal("Provider is nil after concurrent SetProvider")
	}
}

func TestHeartbeat(t *testing.T) {
	md := newMockDiscovery("test")
	var registered *ServiceInstance
	md.registerFn = func(inst *ServiceInstance) error {
		registered = inst
		return nil
	}
	app := New(md)

	inst := &ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	err := app.Heartbeat(inst)
	if err != nil {
		t.Fatalf("Heartbeat returned error: %v", err)
	}
	if registered == nil {
		t.Fatal("Heartbeat did not call Register")
	}
	if registered.ID != "1" {
		t.Fatalf("expected instance ID '1', got %q", registered.ID)
	}
}

func TestHeartbeat_Error(t *testing.T) {
	expectedErr := errors.New("heartbeat failed")
	md := newMockDiscovery("test")
	md.registerFn = func(*ServiceInstance) error { return expectedErr }
	app := New(md)

	err := app.Heartbeat(&ServiceInstance{Name: "svc"})
	if err != expectedErr {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
}

func TestClose(t *testing.T) {
	md := newMockDiscovery("test")
	app := New(md)

	// populate watchers
	_, _ = app.Watch("svc1")
	_, _ = app.Watch("svc2")

	app.Close()
	// Close should not panic; watchers cleared
}

func TestServiceInstance_Defaults(t *testing.T) {
	inst := &ServiceInstance{
		Name: "test-svc",
		ID:   "inst-1",
		IP:   "127.0.0.1",
		Port: 9090,
	}
	if inst.Status != "" {
		t.Fatalf("expected empty Status by default, got %q", inst.Status)
	}
	if inst.TTL != 0 {
		t.Fatalf("expected zero TTL by default, got %v", inst.TTL)
	}
}

func TestServiceInstance_WithMetadata(t *testing.T) {
	inst := &ServiceInstance{
		Name:     "test-svc",
		Metadata: map[string]string{"zone": "us-east-1", "version": "1.0"},
	}
	if inst.Metadata["zone"] != "us-east-1" {
		t.Fatalf("expected zone 'us-east-1', got %q", inst.Metadata["zone"])
	}
}

func TestStatusConstants(t *testing.T) {
	if StatusUp != "UP" {
		t.Fatalf("StatusUp expected 'UP', got %q", StatusUp)
	}
	if StatusDown != "DOWN" {
		t.Fatalf("StatusDown expected 'DOWN', got %q", StatusDown)
	}
	if StatusStarting != "STARTING" {
		t.Fatalf("StatusStarting expected 'STARTING', got %q", StatusStarting)
	}
	if StatusOutOfService != "OUT_OF_SERVICE" {
		t.Fatalf("StatusOutOfService expected 'OUT_OF_SERVICE', got %q", StatusOutOfService)
	}
}

func TestNew_WatchersInit(t *testing.T) {
	md := newMockDiscovery("test")
	app := New(md)

	if app.watchers == nil {
		t.Fatal("watchers map should be initialized")
	}
}

func TestApp_InterfaceSatisfaction(t *testing.T) {
	// Verify that mockDiscovery satisfies the Discovery interface
	var _ Discovery = (*mockDiscovery)(nil)
}

func TestDiscover_EmptyResult(t *testing.T) {
	md := newMockDiscovery("test")
	md.discoverFn = func(string) ([]*ServiceInstance, error) { return []*ServiceInstance{}, nil }
	app := New(md)

	instances, err := app.Discover("unknown-svc")
	if err != nil {
		t.Fatalf("Discover returned error: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances, got %d", len(instances))
	}
}
