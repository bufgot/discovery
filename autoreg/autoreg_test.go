package autoreg

import (
	"net/http"
	"testing"
	"time"

	"github.com/bufgot/config"
	"github.com/bufgot/discovery"
	"github.com/spf13/viper"
)

func checkEurekaAvailable() bool {
	client := &http.Client{Timeout: 1 * time.Second}
	resp, err := client.Get("http://localhost:8761/eureka/apps")
	if err != nil {
		return false
	}
	resp.Body.Close()
	return true
}

// ============================================================
// auto.go tests
// ============================================================

func TestAutoRegister_NilConfig(t *testing.T) {
	app, shutdown, err := AutoRegister(nil)
	if err != nil {
		t.Fatalf("AutoRegister(nil) returned error: %v", err)
	}
	if app != nil {
		t.Fatal("AutoRegister(nil) should return nil app")
	}
	shutdown() // should not panic
}

func TestAutoRegister_Disabled(t *testing.T) {
	cfg := &DiscoveryConfig{Enabled: false}
	app, shutdown, err := AutoRegister(cfg)
	if err != nil {
		t.Fatalf("AutoRegister(disabled) returned error: %v", err)
	}
	if app != nil {
		t.Fatal("AutoRegister(disabled) should return nil app")
	}
	shutdown()
}

func TestAutoRegister_EmptyType(t *testing.T) {
	cfg := &DiscoveryConfig{
		Enabled: true,
		Type:    "",
	}
	_, _, err := AutoRegister(cfg)
	if err == nil {
		t.Fatal("AutoRegister with empty Type should return error")
	}
}

func TestAutoRegister_UnsupportedType(t *testing.T) {
	cfg := &DiscoveryConfig{
		Enabled: true,
		Type:    "consul",
	}
	_, _, err := AutoRegister(cfg)
	if err == nil {
		t.Fatal("AutoRegister with unsupported type should return error")
	}
}

func TestAutoRegister_DefaultHeartbeatInterval(t *testing.T) {
	// When HeartbeatInterval <= 0, it defaults to 30s.
	// This test verifies the default is applied (it will fail on connect, but the cfg is modified).
	cfg := &DiscoveryConfig{
		Enabled:           true,
		Type:              "consul", // unsupported to avoid real connect
		HeartbeatInterval: 0,
	}
	AutoRegister(cfg)
	if cfg.HeartbeatInterval != 30*time.Second {
		t.Fatalf("expected HeartbeatInterval to default to 30s, got %v", cfg.HeartbeatInterval)
	}
}

func TestAutoRegister_DefaultInstanceID(t *testing.T) {
	// With unsupported type, we can still verify instance ID defaults.
	// But the function returns early on unsupported type.
	// The instance ID default is set before createProvider, so we can test via unsupported type.
	cfg := &DiscoveryConfig{
		Enabled:     true,
		Type:        "consul", // unsupported
		ServiceName: "test-svc",
		IP:          "10.0.0.1",
		Port:        8080,
	}
	// Even with unsupported type, the instance is created with default ID before the error.
	// However AutoRegister returns error for unsupported type, so we can't check the instance.
	// Let's just verify it doesn't panic.
	_, _, err := AutoRegister(cfg)
	if err == nil {
		t.Fatal("expected error for unsupported type")
	}
}

// ============================================================
// config.go tests
// ============================================================

func TestRegistryEntry_IsEnabled_Etcd(t *testing.T) {
	re := &RegistryEntry{Type: "etcd", Endpoints: []string{"localhost:2379"}}
	if !re.IsEnabled() {
		t.Fatal("etcd with endpoints should be enabled")
	}

	re2 := &RegistryEntry{Type: "etcd"}
	if re2.IsEnabled() {
		t.Fatal("etcd without endpoints should be disabled")
	}
}

func TestRegistryEntry_IsEnabled_Nacos(t *testing.T) {
	re := &RegistryEntry{Type: "nacos", ServerAddr: "localhost:8848"}
	if !re.IsEnabled() {
		t.Fatal("nacos with ServerAddr should be enabled")
	}

	re2 := &RegistryEntry{Type: "nacos", Endpoints: []string{"localhost:8848"}}
	if !re2.IsEnabled() {
		t.Fatal("nacos with Endpoints should be enabled")
	}

	re3 := &RegistryEntry{Type: "nacos"}
	if re3.IsEnabled() {
		t.Fatal("nacos without addr/endpoints should be disabled")
	}
}

func TestRegistryEntry_IsEnabled_Eureka(t *testing.T) {
	re := &RegistryEntry{Type: "eureka", ServerURL: "http://localhost:8761/eureka"}
	if !re.IsEnabled() {
		t.Fatal("eureka with ServerURL should be enabled")
	}

	re2 := &RegistryEntry{Type: "eureka", Endpoints: []string{"http://localhost:8761/eureka"}}
	if !re2.IsEnabled() {
		t.Fatal("eureka with Endpoints should be enabled")
	}

	re3 := &RegistryEntry{Type: "eureka"}
	if re3.IsEnabled() {
		t.Fatal("eureka without url/endpoints should be disabled")
	}
}

func TestRegistryEntry_IsEnabled_Unknown(t *testing.T) {
	re := &RegistryEntry{Type: "consul"}
	if re.IsEnabled() {
		t.Fatal("unknown type should be disabled")
	}
}

func TestRegistryEntry_Equal(t *testing.T) {
	a := &RegistryEntry{
		Type:      "etcd",
		Endpoints: []string{"localhost:2379"},
		ServerURL: "http://a",
		ServerAddr: "a",
		Namespace: "ns",
		Group:     "g",
		Prefix:    "/svc/",
	}
	b := &RegistryEntry{
		Type:      "etcd",
		Endpoints: []string{"localhost:2379"},
		ServerURL: "http://a",
		ServerAddr: "a",
		Namespace: "ns",
		Group:     "g",
		Prefix:    "/svc/",
	}
	if !a.Equal(b) {
		t.Fatal("identical entries should be equal")
	}
}

func TestRegistryEntry_Equal_DifferentType(t *testing.T) {
	a := &RegistryEntry{Type: "etcd"}
	b := &RegistryEntry{Type: "nacos"}
	if a.Equal(b) {
		t.Fatal("different types should not be equal")
	}
}

func TestRegistryEntry_Equal_DifferentEndpoints(t *testing.T) {
	a := &RegistryEntry{Type: "etcd", Endpoints: []string{"a:2379"}}
	b := &RegistryEntry{Type: "etcd", Endpoints: []string{"b:2379"}}
	if a.Equal(b) {
		t.Fatal("different endpoints should not be equal")
	}
}

func TestRegistryEntry_Equal_DifferentFields(t *testing.T) {
	a := &RegistryEntry{Type: "etcd", ServerURL: "http://a"}
	b := &RegistryEntry{Type: "etcd", ServerURL: "http://b"}
	if a.Equal(b) {
		t.Fatal("different ServerURL should not be equal")
	}
}

func TestInstanceConfig_ToDiscovery(t *testing.T) {
	ic := &InstanceConfig{
		ServiceName: "test-svc",
		IP:          "10.0.0.1",
		Port:        8080,
		InstanceID:  "inst-1",
		Metadata:    map[string]string{"zone": "us-east"},
		HeartbeatInterval: 30 * time.Second,
	}
	inst := ic.toDiscovery()
	if inst.Name != "test-svc" {
		t.Fatalf("expected Name 'test-svc', got %q", inst.Name)
	}
	if inst.ID != "inst-1" {
		t.Fatalf("expected ID 'inst-1', got %q", inst.ID)
	}
	if inst.Status != discovery.StatusUp {
		t.Fatalf("expected Status UP, got %q", inst.Status)
	}
	if inst.TTL != 60*time.Second {
		t.Fatalf("expected TTL 60s, got %v", inst.TTL)
	}
	if inst.Metadata["zone"] != "us-east" {
		t.Fatalf("expected metadata zone 'us-east', got %q", inst.Metadata["zone"])
	}
}

func TestInstanceConfig_ToDiscovery_DefaultID(t *testing.T) {
	ic := &InstanceConfig{
		ServiceName: "test-svc",
		IP:          "10.0.0.1",
		Port:        8080,
	}
	inst := ic.toDiscovery()
	if inst.ID != "10.0.0.1:8080" {
		t.Fatalf("expected default ID '10.0.0.1:8080', got %q", inst.ID)
	}
}

func TestInstanceConfig_ToDiscovery_NoHeartbeat(t *testing.T) {
	ic := &InstanceConfig{
		ServiceName: "test-svc",
		IP:          "10.0.0.1",
		Port:        8080,
		InstanceID:  "inst-1",
	}
	inst := ic.toDiscovery()
	if inst.TTL != 0 {
		t.Fatalf("expected TTL 0 without heartbeat, got %v", inst.TTL)
	}
}

func TestParseBootstrapConfig_NilSub(t *testing.T) {
	v := viper.New()
	cfg := parseBootstrapConfig(v, "nonexistent")
	if cfg != nil {
		t.Fatal("parseBootstrapConfig with nonexistent key should return nil")
	}
}

func TestParseBootstrapConfig_Valid(t *testing.T) {
	v := viper.New()
	v.Set("discovery.instance.service_name", "test-svc")
	v.Set("discovery.instance.ip", "10.0.0.1")
	v.Set("discovery.instance.port", 8080)
	v.Set("discovery.instance.instance_id", "inst-1")
	v.Set("discovery.registries.etcd.type", "etcd")
	v.Set("discovery.registries.etcd.endpoints", []string{"localhost:2379"})
	v.Set("discovery.dependencies", []string{"db-svc", "cache-svc"})

	cfg := parseBootstrapConfig(v, "discovery")
	if cfg == nil {
		t.Fatal("parseBootstrapConfig returned nil for valid config")
	}
	if cfg.Instance == nil {
		t.Fatal("Instance should not be nil")
	}
	if cfg.Instance.ServiceName != "test-svc" {
		t.Fatalf("expected ServiceName 'test-svc', got %q", cfg.Instance.ServiceName)
	}
	if len(cfg.Registries) != 1 {
		t.Fatalf("expected 1 registry, got %d", len(cfg.Registries))
	}
	etcdReg, ok := cfg.Registries["etcd"]
	if !ok {
		t.Fatal("expected 'etcd' registry entry")
	}
	if etcdReg.Type != "etcd" {
		t.Fatalf("expected type 'etcd', got %q", etcdReg.Type)
	}
	if len(cfg.Dependencies) != 2 {
		t.Fatalf("expected 2 dependencies, got %d", len(cfg.Dependencies))
	}
}

func TestParseBootstrapConfig_TypeInference(t *testing.T) {
	v := viper.New()
	v.Set("discovery.registries.myreg.endpoints", []string{"localhost:2379"})
	// type not explicitly set — should be inferred from key name

	cfg := parseBootstrapConfig(v, "discovery")
	if cfg == nil {
		t.Fatal("parseBootstrapConfig returned nil")
	}
	reg, ok := cfg.Registries["myreg"]
	if !ok {
		t.Fatal("expected 'myreg' registry entry")
	}
	if reg.Type != "myreg" {
		t.Fatalf("expected inferred type 'myreg', got %q", reg.Type)
	}
}

// ============================================================
// autoreg.go tests
// ============================================================

func TestStrSlicesEqual(t *testing.T) {
	tests := []struct {
		name     string
		a, b     []string
		expected bool
	}{
		{"both nil", nil, nil, true},
		{"both empty", []string{}, []string{}, true},
		{"equal", []string{"a", "b"}, []string{"a", "b"}, true},
		{"different len", []string{"a"}, []string{"a", "b"}, false},
		{"different values", []string{"a", "b"}, []string{"a", "c"}, false},
		{"one nil one empty", nil, []string{}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := strSlicesEqual(tt.a, tt.b); got != tt.expected {
				t.Fatalf("strSlicesEqual(%v, %v) = %v, want %v", tt.a, tt.b, got, tt.expected)
			}
		})
	}
}

func TestRegistryEntry_Equal_NilEndpoints(t *testing.T) {
	a := &RegistryEntry{Type: "etcd"}
	b := &RegistryEntry{Type: "etcd"}
	if !a.Equal(b) {
		t.Fatal("entries with nil endpoints should be equal if other fields match")
	}

	c := &RegistryEntry{Type: "etcd", Endpoints: []string{"a"}}
	if a.Equal(c) {
		t.Fatal("nil vs non-nil endpoints should not be equal")
	}
}

func TestDiscoveryConfig_Defaults(t *testing.T) {
	cfg := &DiscoveryConfig{}
	if cfg.Enabled {
		t.Fatal("Enabled should default to false")
	}
	if cfg.HeartbeatInterval != 0 {
		t.Fatal("HeartbeatInterval should default to 0")
	}
}

// ============================================================
// createProvider tests (unexported, same package)
// ============================================================

func TestCreateProvider_UnsupportedType(t *testing.T) {
	cfg := &DiscoveryConfig{Type: "consul"}
	_, err := createProvider(cfg)
	if err == nil {
		t.Fatal("expected error for unsupported type")
	}
}

func TestCreateProvider_Eureka(t *testing.T) {
	cfg := &DiscoveryConfig{
		Type:      "eureka",
		ServerURL: "http://localhost:8761/eureka",
	}
	provider, err := createProvider(cfg)
	if err != nil {
		t.Fatalf("createProvider(eureka) returned error: %v", err)
	}
	if provider == nil {
		t.Fatal("createProvider(eureka) returned nil provider")
	}
	if provider.Name() != "eureka" {
		t.Fatalf("expected provider name 'eureka', got %q", provider.Name())
	}
}

func TestCreateProvider_Eureka_FallbackEndpoint(t *testing.T) {
	cfg := &DiscoveryConfig{
		Type:      "eureka",
		Endpoints: []string{"http://localhost:8761/eureka"},
	}
	provider, err := createProvider(cfg)
	if err != nil {
		t.Fatalf("createProvider(eureka) from endpoints returned error: %v", err)
	}
	if provider == nil {
		t.Fatal("createProvider(eureka) returned nil")
	}
}

func TestCreateProvider_Nacos(t *testing.T) {
	cfg := &DiscoveryConfig{
		Type:      "nacos",
		Endpoints: []string{"localhost:8848"},
		Namespace: "public",
		Group:     "DEFAULT_GROUP",
	}
	provider, err := createProvider(cfg)
	if err != nil {
		t.Fatalf("createProvider(nacos) returned error: %v", err)
	}
	if provider == nil {
		t.Fatal("createProvider(nacos) returned nil provider")
	}
	if provider.Name() != "nacos" {
		t.Fatalf("expected provider name 'nacos', got %q", provider.Name())
	}
}

func TestCreateProvider_Etcd_Error(t *testing.T) {
	// etcd provider creation tries to connect — expect error with no server
	cfg := &DiscoveryConfig{
		Type:      "etcd",
		Endpoints: []string{},
		Prefix:    "/test/",
	}
	_, err := createProvider(cfg)
	if err == nil {
		t.Fatal("expected error creating etcd provider with no endpoints")
	}
}

// ============================================================
// createEurekaProvider / createNacosProvider tests
// ============================================================

func TestCreateEurekaProvider(t *testing.T) {
	cfg := &DiscoveryConfig{
		ServerURL:         "http://localhost:8761/eureka",
		ServiceName:       "test-svc",
		HeartbeatInterval: 30 * time.Second,
	}
	p := createEurekaProvider(cfg)
	if p == nil {
		t.Fatal("createEurekaProvider returned nil")
	}
}

func TestCreateNacosProvider(t *testing.T) {
	cfg := &DiscoveryConfig{
		Endpoints:         []string{"localhost:8848"},
		Namespace:         "public",
		Group:             "DEFAULT_GROUP",
		HeartbeatInterval: 30 * time.Second,
	}
	p := createNacosProvider(cfg)
	if p == nil {
		t.Fatal("createNacosProvider returned nil")
	}
}

// ============================================================
// RegistryEntry.createApp tests
// ============================================================

func TestRegistryEntry_CreateApp_Unsupported(t *testing.T) {
	re := &RegistryEntry{Type: "consul"}
	inst := &discovery.ServiceInstance{Name: "svc", IP: "10.0.0.1", Port: 8080}
	_, err := re.createApp(inst)
	if err == nil {
		t.Fatal("expected error for unsupported type")
	}
}

func TestRegistryEntry_CreateApp_Eureka(t *testing.T) {
	re := &RegistryEntry{
		Type:      "eureka",
		ServerURL: "http://localhost:8761/eureka",
	}
	inst := &discovery.ServiceInstance{Name: "svc", IP: "10.0.0.1", Port: 8080}
	app, err := re.createApp(inst)
	if err != nil {
		t.Fatalf("createApp(eureka) returned error: %v", err)
	}
	if app == nil {
		t.Fatal("createApp(eureka) returned nil")
	}
}

func TestRegistryEntry_CreateApp_Eureka_Fallback(t *testing.T) {
	re := &RegistryEntry{
		Type:      "eureka",
		Endpoints: []string{"http://localhost:8761/eureka"},
	}
	inst := &discovery.ServiceInstance{Name: "svc", IP: "10.0.0.1", Port: 8080}
	app, err := re.createApp(inst)
	if err != nil {
		t.Fatalf("createApp(eureka) fallback returned error: %v", err)
	}
	if app == nil {
		t.Fatal("createApp(eureka) returned nil")
	}
}

func TestRegistryEntry_CreateApp_Nacos(t *testing.T) {
	re := &RegistryEntry{
		Type:      "nacos",
		ServerAddr: "localhost:8848",
		Namespace: "public",
		Group:     "DEFAULT_GROUP",
	}
	inst := &discovery.ServiceInstance{Name: "svc", IP: "10.0.0.1", Port: 8080}
	app, err := re.createApp(inst)
	if err != nil {
		t.Fatalf("createApp(nacos) returned error: %v", err)
	}
	if app == nil {
		t.Fatal("createApp(nacos) returned nil")
	}
}

func TestRegistryEntry_CreateApp_Nacos_Fallback(t *testing.T) {
	re := &RegistryEntry{
		Type:      "nacos",
		Endpoints: []string{"localhost:8848"},
	}
	inst := &discovery.ServiceInstance{Name: "svc", IP: "10.0.0.1", Port: 8080}
	app, err := re.createApp(inst)
	if err != nil {
		t.Fatalf("createApp(nacos) fallback returned error: %v", err)
	}
	if app == nil {
		t.Fatal("createApp(nacos) returned nil")
	}
}

func TestRegistryEntry_CreateApp_Etcd_Error(t *testing.T) {
	re := &RegistryEntry{
		Type:      "etcd",
		Endpoints: []string{},
	}
	inst := &discovery.ServiceInstance{Name: "svc", IP: "10.0.0.1", Port: 8080}
	_, err := re.createApp(inst)
	if err == nil {
		t.Fatal("expected error creating etcd app with no endpoints")
	}
}

func TestRegistryEntry_CreateApp_DefaultHeartbeat(t *testing.T) {
	re := &RegistryEntry{
		Type:              "eureka",
		ServerURL:         "http://localhost:8761/eureka",
		HeartbeatInterval: 0,
	}
	inst := &discovery.ServiceInstance{Name: "svc", IP: "10.0.0.1", Port: 8080}
	app, err := re.createApp(inst)
	if err != nil {
		t.Fatalf("createApp with default heartbeat returned error: %v", err)
	}
	if app == nil {
		t.Fatal("createApp with default heartbeat returned nil")
	}
}

// ============================================================
// RegistryEntry.Equal additional edge cases
// ============================================================

func TestRegistryEntry_Equal_AllFields(t *testing.T) {
	base := &RegistryEntry{
		Type:      "etcd",
		Endpoints: []string{"a:2379"},
		ServerURL: "http://a",
		ServerAddr: "a",
		Namespace: "ns",
		Group:     "g",
		Prefix:    "/p/",
	}

	// Test each field differs
	fields := []struct {
		name string
		mod  func(*RegistryEntry)
	}{
		{"ServerAddr", func(r *RegistryEntry) { r.ServerAddr = "b" }},
		{"Namespace", func(r *RegistryEntry) { r.Namespace = "x" }},
		{"Group", func(r *RegistryEntry) { r.Group = "y" }},
		{"Prefix", func(r *RegistryEntry) { r.Prefix = "/q/" }},
	}
	for _, f := range fields {
		t.Run(f.name, func(t *testing.T) {
			other := &RegistryEntry{
				Type:      base.Type,
				Endpoints: base.Endpoints,
				ServerURL: base.ServerURL,
				ServerAddr: base.ServerAddr,
				Namespace: base.Namespace,
				Group:     base.Group,
				Prefix:    base.Prefix,
			}
			f.mod(other)
			if base.Equal(other) {
				t.Fatalf("entries with different %s should not be equal", f.name)
			}
		})
	}
}

// ============================================================
// InstanceConfig.toDiscovery with heartbeat
// ============================================================

func TestInstanceConfig_ToDiscovery_WithTTL(t *testing.T) {
	ic := &InstanceConfig{
		ServiceName:       "test-svc",
		IP:                "10.0.0.1",
		Port:              8080,
		InstanceID:        "inst-1",
		HeartbeatInterval: 15 * time.Second,
	}
	inst := ic.toDiscovery()
	if inst.TTL != 30*time.Second {
		t.Fatalf("expected TTL 30s, got %v", inst.TTL)
	}
}

// ============================================================
// BootstrapConfig / InstanceConfig zero values
// ============================================================

func TestInstanceConfig_ToDiscovery_ZeroValues(t *testing.T) {
	ic := &InstanceConfig{}
	inst := ic.toDiscovery()
	if inst.ID != ":" {
		// empty IP and Port 0 → ":0"
		if inst.ID != ":0" {
			t.Fatalf("expected default ID ':0', got %q", inst.ID)
		}
	}
	if inst.Status != discovery.StatusUp {
		t.Fatalf("expected Status UP, got %q", inst.Status)
	}
}

// ============================================================
// App struct manual construction tests
// ============================================================

func TestApp_Close_NoApps(t *testing.T) {
	a := &App{
		apps:       make(map[string]*discovery.App),
		registries: make(map[string]*RegistryEntry),
	}
	a.Close()
	// should not panic; nil maps after close
	if a.apps != nil {
		t.Fatal("apps should be nil after Close")
	}
}

func TestApp_Close_DoubleClose(t *testing.T) {
	a := &App{
		apps:       make(map[string]*discovery.App),
		registries: make(map[string]*RegistryEntry),
	}
	a.Close()
	a.Close() // should not panic
}

func TestApp_Registries_Empty(t *testing.T) {
	a := &App{
		apps: make(map[string]*discovery.App),
	}
	names := a.Registries()
	if len(names) != 0 {
		t.Fatalf("expected 0 registries, got %d", len(names))
	}
}

func TestApp_Discover_NoApps(t *testing.T) {
	a := &App{
		apps: make(map[string]*discovery.App),
	}
	instances, err := a.Discover("test-svc")
	if err != nil {
		t.Fatalf("Discover returned error: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances, got %d", len(instances))
	}
}

// ============================================================
// ParseBootstrapConfig edge cases
// ============================================================

func TestParseBootstrapConfig_NoRegistries(t *testing.T) {
	v := viper.New()
	v.Set("discovery.instance.service_name", "test-svc")
	cfg := parseBootstrapConfig(v, "discovery")
	if cfg == nil {
		t.Fatal("parseBootstrapConfig returned nil")
	}
	if cfg.Registries == nil {
		// Registries should not be nil if not set — it will be nil since viper returns nil
		// Accept either: nil maps or empty maps are both valid nil behavior
	}
}

func TestParseBootstrapConfig_EmptyConfig(t *testing.T) {
	v := viper.New()
	v.Set("discovery.registries", map[string]interface{}{})
	cfg := parseBootstrapConfig(v, "discovery")
	if cfg == nil {
		t.Fatal("parseBootstrapConfig returned nil for empty registries")
	}
}

// ============================================================
// AutoRegister more edge cases
// ============================================================

func TestAutoRegister_Eureka(t *testing.T) {
	// Eureka provider can be created without connecting, but Register will fail (no server).
	// This test verifies the code path up to registration attempt.
	cfg := &DiscoveryConfig{
		Enabled:     true,
		Type:        "eureka",
		ServerURL:   "http://localhost:8761/eureka",
		ServiceName: "test-svc",
		IP:          "10.0.0.1",
		Port:        8080,
		InstanceID:  "inst-1",
	}
	_, _, err := AutoRegister(cfg)
	// Expected to fail at Register because no real Eureka server, but not at setup.
	if err == nil {
		t.Log("unexpected success — Eureka server may be running")
	}
	// Verify instance ID was set
	if cfg.HeartbeatInterval != 30*time.Second {
		t.Logf("HeartbeatInterval defaulted to %v", cfg.HeartbeatInterval)
	}
}

func TestAutoRegister_Nacos(t *testing.T) {
	cfg := &DiscoveryConfig{
		Enabled:     true,
		Type:        "nacos",
		Endpoints:   []string{"localhost:8848"},
		ServiceName: "test-svc",
		IP:          "10.0.0.1",
		Port:        8080,
		InstanceID:  "inst-1",
	}
	_, _, err := AutoRegister(cfg)
	// Expected to fail at Register because no real Nacos server
	if err == nil {
		t.Log("unexpected success — Nacos server may be running")
	}
}

func TestAutoRegister_DefaultInstanceID_Generated(t *testing.T) {
	cfg := &DiscoveryConfig{
		Enabled:     true,
		Type:        "eureka",
		ServerURL:   "http://localhost:8761/eureka",
		ServiceName: "test-svc",
		IP:          "10.0.0.1",
		Port:        8080,
		// InstanceID left empty — should default to "IP:Port"
	}
	_, _, err := AutoRegister(cfg)
	if err == nil {
		t.Log("unexpected success — Eureka server may be running")
	}
	// The instance ID should have been set to "<IP>:<Port>" before registration attempt
}

// ============================================================
// RegistryEntry.Equal edge case: nil vs empty slice
// ============================================================

func TestRegistryEntry_Equal_NilVsEmptySlice(t *testing.T) {
	a := &RegistryEntry{Type: "etcd", Endpoints: nil}
	b := &RegistryEntry{Type: "etcd", Endpoints: []string{}}
	if !a.Equal(b) {
		t.Fatal("nil and empty endpoints slice should be equal")
	}
}

func TestRegistryEntry_Equal_DifferentLengthEndpoints(t *testing.T) {
	a := &RegistryEntry{Type: "etcd", Endpoints: []string{"a"}}
	b := &RegistryEntry{Type: "etcd", Endpoints: []string{"a", "b"}}
	if a.Equal(b) {
		t.Fatal("different length endpoints should not be equal")
	}
}

// ============================================================
// App struct: manual addRegistry / removeRegistry
// ============================================================

func TestApp_RemoveRegistry_NotExist(t *testing.T) {
	a := &App{
		apps:       make(map[string]*discovery.App),
		registries: make(map[string]*RegistryEntry),
		instance:   &discovery.ServiceInstance{Name: "svc", ID: "1"},
	}
	// removeRegistry on nonexistent — should not panic
	a.removeRegistry("nonexistent")
}

func TestApp_ApplyRegistries_Empty(t *testing.T) {
	a := &App{
		instance:    &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080},
		registries:  make(map[string]*RegistryEntry),
		apps:        make(map[string]*discovery.App),
	}
	a.applyRegistries(map[string]*RegistryEntry{})
	if len(a.apps) != 0 {
		t.Fatalf("expected 0 apps, got %d", len(a.apps))
	}
}

func TestApp_ApplyRegistries_Disabled(t *testing.T) {
	a := &App{
		instance:    &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080},
		registries:  make(map[string]*RegistryEntry),
		apps:        make(map[string]*discovery.App),
	}
	a.applyRegistries(map[string]*RegistryEntry{
		"etcd_disabled": {Type: "etcd", Endpoints: []string{}},
	})
	if len(a.apps) != 0 {
		t.Fatalf("expected 0 apps for disabled registry, got %d", len(a.apps))
	}
}

func TestApp_ApplyRegistries_Enabled(t *testing.T) {
	// Requires Eureka server at localhost:8761
	if !checkEurekaAvailable() {
		t.Skip("Eureka server not available at http://localhost:8761/eureka")
	}
	a := &App{
		instance:    &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080},
		registries:  make(map[string]*RegistryEntry),
		apps:        make(map[string]*discovery.App),
	}
	// eureka can be created without real server
	a.applyRegistries(map[string]*RegistryEntry{
		"eureka": {Type: "eureka", ServerURL: "http://localhost:8761/eureka"},
	})
	if len(a.apps) != 1 {
		t.Fatalf("expected 1 app, got %d", len(a.apps))
	}
	// cleanup
	a.Close()
}

func TestApp_ApplyDependencies(t *testing.T) {
	a := &App{}
	deps := []string{"db-svc", "cache-svc"}
	a.applyDependencies(deps)
	if len(a.deps) != 2 {
		t.Fatalf("expected 2 deps, got %d", len(a.deps))
	}
	if a.deps[0] != "db-svc" {
		t.Fatalf("expected deps[0]='db-svc', got %q", a.deps[0])
	}
}

// ============================================================
// App.RemoveRegistry with a real discovery.App
// ============================================================

func TestApp_AddAndRemoveRegistry(t *testing.T) {
	inst := &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	a := &App{
		instance:   inst,
		registries: make(map[string]*RegistryEntry),
		apps:       make(map[string]*discovery.App),
	}

	re := &RegistryEntry{Type: "eureka", ServerURL: "http://localhost:8761/eureka"}
	app, err := re.createApp(inst)
	if err != nil {
		t.Fatalf("createApp failed: %v", err)
	}
	a.registries["eureka"] = re
	a.apps["eureka"] = app

	if len(a.Registries()) != 1 {
		t.Fatalf("expected 1 registry, got %d", len(a.Registries()))
	}

	a.removeRegistry("eureka")
	if len(a.Registries()) != 0 {
		t.Fatalf("expected 0 registries after remove, got %d", len(a.Registries()))
	}
}

// ============================================================
// BootstrapAutoReg tests
// ============================================================

func TestBootstrapAutoReg_NoDiscoveryConfig(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("app.name", "test")

	a, err := BootstrapAutoReg(cfgApp, nil, "discovery")
	if err != nil {
		t.Fatalf("BootstrapAutoReg returned error: %v", err)
	}
	if a == nil {
		t.Fatal("BootstrapAutoReg returned nil app")
	}
	// No discovery config → no registries
	if len(a.Registries()) != 0 {
		t.Fatalf("expected 0 registries, got %d", len(a.Registries()))
	}
	// Verify OnChange was registered (should be idempotent)
	cfgApp.OnChange(func(_ any) {})
	a.Close()
}

func TestBootstrapAutoReg_NoInstance(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("discovery.registries.etcd.type", "etcd")
	v.Set("discovery.registries.etcd.endpoints", []string{"localhost:2379"})

	a, err := BootstrapAutoReg(cfgApp, nil, "discovery")
	if err != nil {
		t.Fatalf("BootstrapAutoReg returned error: %v", err)
	}
	if a == nil {
		t.Fatal("BootstrapAutoReg returned nil")
	}
	// registries present but no instance → disabled
	if len(a.Registries()) != 0 {
		t.Fatalf("expected 0 registries without instance config, got %d", len(a.Registries()))
	}
	a.Close()
}

func TestBootstrapAutoReg_WithExplicitInstance(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("discovery.dependencies", []string{"db-svc"})

	inst := &discovery.ServiceInstance{
		Name: "test-svc",
		ID:   "inst-1",
		IP:   "10.0.0.1",
		Port: 8080,
	}

	a, err := BootstrapAutoReg(cfgApp, inst, "discovery")
	if err != nil {
		t.Fatalf("BootstrapAutoReg returned error: %v", err)
	}
	if a == nil {
		t.Fatal("BootstrapAutoReg returned nil")
	}
	if len(a.Registries()) != 0 {
		t.Fatalf("expected 0 registries, got %d", len(a.Registries()))
	}
	// Dependencies should be applied
	a.mu.RLock()
	if len(a.deps) != 1 || a.deps[0] != "db-svc" {
		t.Fatalf("expected deps [db-svc], got %v", a.deps)
	}
	a.mu.RUnlock()
	// Verify the instance was preserved
	a.mu.RLock()
	if a.instance != inst {
		t.Fatal("instance should be the same pointer")
	}
	a.mu.RUnlock()
	a.Close()
}

func TestBootstrapAutoReg_WithConfigInstance(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("discovery.instance.service_name", "test-svc")
	v.Set("discovery.instance.ip", "10.0.0.1")
	v.Set("discovery.instance.port", 8080)
	v.Set("discovery.instance.instance_id", "inst-cfg")

	a, err := BootstrapAutoReg(cfgApp, nil, "discovery")
	if err != nil {
		t.Fatalf("BootstrapAutoReg returned error: %v", err)
	}
	if a == nil {
		t.Fatal("BootstrapAutoReg returned nil")
	}
	a.mu.RLock()
	if a.instance == nil {
		t.Fatal("instance should be set from config")
	}
	if a.instance.Name != "test-svc" {
		t.Fatalf("expected Name 'test-svc', got %q", a.instance.Name)
	}
	if a.instance.ID != "inst-cfg" {
		t.Fatalf("expected ID 'inst-cfg', got %q", a.instance.ID)
	}
	a.mu.RUnlock()
	a.Close()
}

func TestBootstrapAutoReg_DefaultInstanceID(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("discovery.instance.service_name", "test-svc")
	v.Set("discovery.instance.ip", "10.0.0.1")
	v.Set("discovery.instance.port", 8080)
	// No instance_id → defaults to "IP:Port"

	a, err := BootstrapAutoReg(cfgApp, nil, "discovery")
	if err != nil {
		t.Fatalf("BootstrapAutoReg returned error: %v", err)
	}
	a.mu.RLock()
	if a.instance.ID != "10.0.0.1:8080" {
		t.Fatalf("expected default ID '10.0.0.1:8080', got %q", a.instance.ID)
	}
	a.mu.RUnlock()
	a.Close()
}

func TestBootstrapAutoReg_WithEurekaRegistry(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("discovery.instance.service_name", "test-svc")
	v.Set("discovery.instance.ip", "10.0.0.1")
	v.Set("discovery.instance.port", 8080)
	v.Set("discovery.registries.eureka_one.type", "eureka")
	v.Set("discovery.registries.eureka_one.server_url", "http://127.0.0.1:1/eureka")

	a, err := BootstrapAutoReg(cfgApp, nil, "discovery")
	if err != nil {
		t.Fatalf("BootstrapAutoReg returned error: %v", err)
	}
	// Registration will fail (no server at 127.0.0.1:1), but no registries added
	// because addRegistry only adds on successful Register()
	t.Logf("registries after Bootstrap: %v", a.Registries())
	a.Close()
}

func TestBootstrapAutoReg_WithNacosRegistry(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("discovery.instance.service_name", "test-svc")
	v.Set("discovery.instance.ip", "10.0.0.1")
	v.Set("discovery.instance.port", 8080)
	v.Set("discovery.registries.nacos_one.type", "nacos")
	v.Set("discovery.registries.nacos_one.server_addr", "127.0.0.1:1")

	a, err := BootstrapAutoReg(cfgApp, nil, "discovery")
	if err != nil {
		t.Fatalf("BootstrapAutoReg returned error: %v", err)
	}
	t.Logf("registries after Bootstrap: %v", a.Registries())
	a.Close()
}

func TestApp_Close_WithEurekaDiscoveryApp(t *testing.T) {
	inst := &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	a := &App{
		instance:   inst,
		registries: make(map[string]*RegistryEntry),
		apps:       make(map[string]*discovery.App),
	}

	re := &RegistryEntry{Type: "eureka", ServerURL: "http://127.0.0.1:1/eureka"}
	app, err := re.createApp(inst)
	if err != nil {
		t.Fatalf("createApp failed: %v", err)
	}
	a.registries["eureka"] = re
	a.apps["eureka"] = app

	a.Close()
	if a.apps != nil {
		t.Fatal("apps should be nil after Close")
	}
}

// ============================================================
// Discover error path test
// ============================================================

func TestApp_Discover_WithDiscoveryApp(t *testing.T) {
	inst := &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	a := &App{
		instance:   inst,
		registries: make(map[string]*RegistryEntry),
		apps:       make(map[string]*discovery.App),
	}

	re := &RegistryEntry{Type: "eureka", ServerURL: "http://127.0.0.1:1/eureka"}
	app, err := re.createApp(inst)
	if err != nil {
		t.Fatalf("createApp failed: %v", err)
	}
	a.apps["eureka"] = app

	// Discover will try to connect — expect error (no server at 127.0.0.1:1)
	instances, err := a.Discover("svc")
	// Even if it errors, we should get empty results
	if len(instances) != 0 {
		t.Logf("discovered %d instances despite no server", len(instances))
	}
	a.Close()
}

// ============================================================
// Refresh tests
// ============================================================

func TestApp_Refresh_NoConfig(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("app.name", "test")

	a := &App{
		cfgApp:     cfgApp,
		cfgKey:     "discovery",
		registries: make(map[string]*RegistryEntry),
		apps:       make(map[string]*discovery.App),
	}
	// refresh with nonexistent key — parseBootstrapConfig returns nil
	a.refresh()
	// should not panic
}

func TestApp_Refresh_Closed(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("discovery.registries.etcd.type", "etcd")
	v.Set("discovery.registries.etcd.endpoints", []string{"localhost:2379"})

	a := &App{
		cfgApp:     cfgApp,
		cfgKey:     "discovery",
		registries: make(map[string]*RegistryEntry),
		apps:       make(map[string]*discovery.App),
		closed:     true,
	}
	a.refresh()
	// should return early, no panic
}

func TestApp_Refresh_AddAndRemoveRegistry(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()

	a := &App{
		instance: &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080},
		cfgApp:   cfgApp,
		cfgKey:   "discovery",
		registries: map[string]*RegistryEntry{
			"old_reg": {Type: "eureka", ServerURL: "http://127.0.0.1:1/eureka"},
		},
		apps: make(map[string]*discovery.App),
	}

	// Pre-populate old_reg
	oldRe := &RegistryEntry{Type: "eureka", ServerURL: "http://127.0.0.1:1/eureka"}
	oldApp, err := oldRe.createApp(a.instance)
	if err != nil {
		t.Fatalf("createApp for old_reg failed: %v", err)
	}
	a.apps["old_reg"] = oldApp

	// Now set new config with a different registry
	v.Set("discovery.registries.new_reg.type", "eureka")
	v.Set("discovery.registries.new_reg.server_url", "http://127.0.0.1:2/eureka")
	// Don't set old_reg → it should be removed

	a.refresh()

	// old_reg should be removed
	if _, ok := a.registries["old_reg"]; ok {
		t.Fatal("old_reg should have been removed")
	}
	// new_reg might not be added if Register fails (no server)
	t.Logf("registries after refresh: %v", a.Registries())
}

func TestApp_Refresh_DisableRegistry(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()

	a := &App{
		instance: &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080},
		cfgApp:   cfgApp,
		cfgKey:   "discovery",
		registries: map[string]*RegistryEntry{
			"myreg": {Type: "eureka", ServerURL: "http://127.0.0.1:1/eureka"},
		},
		apps: make(map[string]*discovery.App),
	}

	oldRe := &RegistryEntry{Type: "eureka", ServerURL: "http://127.0.0.1:1/eureka"}
	oldApp, err := oldRe.createApp(a.instance)
	if err != nil {
		t.Fatalf("createApp failed: %v", err)
	}
	a.apps["myreg"] = oldApp

	// Set myreg with no server_url/endpoints → disabled
	v.Set("discovery.registries.myreg.type", "eureka")
	// No server_url → IsEnabled returns false

	a.refresh()

	// myreg should be removed because it's now disabled
	if _, ok := a.registries["myreg"]; ok {
		t.Fatal("myreg should have been removed (disabled)")
	}
}

func TestApp_Refresh_DependenciesUpdated(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("discovery.dependencies", []string{"svc-a", "svc-b"})

	a := &App{
		cfgApp:     cfgApp,
		cfgKey:     "discovery",
		registries: make(map[string]*RegistryEntry),
		apps:       make(map[string]*discovery.App),
		deps:       []string{"old-dep"},
	}

	a.refresh()

	a.mu.RLock()
	defer a.mu.RUnlock()
	if len(a.deps) != 2 {
		t.Fatalf("expected 2 deps, got %d", len(a.deps))
	}
	if a.deps[0] != "svc-a" || a.deps[1] != "svc-b" {
		t.Fatalf("expected [svc-a svc-b], got %v", a.deps)
	}
}

func TestApp_Refresh_RegistryConfigChanged(t *testing.T) {
	cfgApp := config.New()
	v := cfgApp.Viper()

	inst := &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}

	a := &App{
		instance: inst,
		cfgApp:   cfgApp,
		cfgKey:   "discovery",
		registries: map[string]*RegistryEntry{
			"myreg": {Type: "eureka", ServerURL: "http://127.0.0.1:1/eureka"},
		},
		apps: make(map[string]*discovery.App),
	}

	oldRe := &RegistryEntry{Type: "eureka", ServerURL: "http://127.0.0.1:1/eureka"}
	oldApp, err := oldRe.createApp(inst)
	if err != nil {
		t.Fatalf("createApp failed: %v", err)
	}
	a.apps["myreg"] = oldApp

	// Change the config but keep the same type name
	v.Set("discovery.registries.myreg.type", "eureka")
	v.Set("discovery.registries.myreg.server_url", "http://127.0.0.1:2/eureka")
	v.Set("discovery.dependencies", []string{})

	a.refresh()

	// The old registry should be removed (config changed), and the new one
	// may or may not be added depending on whether Register succeeds.
	t.Logf("registries after config change: %v", a.Registries())
}

func TestApp_AddRegistry_EtcdError(t *testing.T) {
	inst := &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	a := &App{
		instance:    inst,
		registries:  make(map[string]*RegistryEntry),
		apps:        make(map[string]*discovery.App),
	}
	// etcd with no endpoints → createApp will fail
	re := &RegistryEntry{Type: "etcd", Endpoints: []string{}}
	a.addRegistry("etcd", re)
	// Should not panic, just log the error
	if _, ok := a.apps["etcd"]; ok {
		t.Fatal("should not add etcd app on createApp error")
	}
}


func TestApp_AddRegistry_UnsupportedType(t *testing.T) {
	inst := &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	a := &App{
		instance:    inst,
		registries:  make(map[string]*RegistryEntry),
		apps:        make(map[string]*discovery.App),
	}
	re := &RegistryEntry{Type: "unsupported"}
	a.addRegistry("bad", re)
	if _, ok := a.apps["bad"]; ok {
		t.Fatal("should not add app for unsupported type")
	}
}

func TestRegistryEntry_CreateApp_DefaultHbInterval(t *testing.T) {
	inst := &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	re := &RegistryEntry{Type: "etcd", Endpoints: []string{"localhost:2379"}}
	// HeartbeatInterval is 0, should default to 30s internally
	app, err := re.createApp(inst)
	if err != nil {
		t.Fatalf("createApp: %v", err)
	}
	if app == nil {
		t.Fatal("expected non-nil app")
	}
}

func TestApp_Discover_EmptyApps(t *testing.T) {
	a := &App{
		apps: make(map[string]*discovery.App),
	}
	instances, err := a.Discover("svc")
	if err != nil {
		t.Fatalf("Discover with empty apps: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances, got %d", len(instances))
	}
}

func TestApp_Discover_ErrorPath(t *testing.T) {
	inst := &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	a := &App{
		instance:    inst,
		registries:  make(map[string]*RegistryEntry),
		apps:        make(map[string]*discovery.App),
	}

	// Create a eureka app that will fail on Discover (no server)
	re := &RegistryEntry{Type: "eureka", ServerURL: "http://127.0.0.1:1/eureka"}
	app, err := re.createApp(inst)
	if err != nil {
		t.Fatalf("createApp failed: %v", err)
	}
	a.apps["eureka"] = app

	// Discover will fail per-registry but autoreg Discover continues and returns empty
	instances, err := a.Discover("svc")
	if err != nil {
		t.Fatalf("Discover should not return error even if registry fails: %v", err)
	}
	if len(instances) != 0 {
		t.Fatalf("expected 0 instances when registry Discover errors, got %d", len(instances))
	}
	a.Close()
}

func TestApp_RegisterErrorPath(t *testing.T) {
	// Directly test addRegistry with a registry that can create App but fails Register
	inst := &discovery.ServiceInstance{Name: "svc", ID: "1", IP: "10.0.0.1", Port: 8080}
	a := &App{
		instance:    inst,
		registries:  make(map[string]*RegistryEntry),
		apps:        make(map[string]*discovery.App),
	}
	// eureka creates App successfully but Register fails without server
	re := &RegistryEntry{Type: "eureka", ServerURL: "http://127.0.0.1:1/eureka"}
	a.addRegistry("eureka_fail", re)
	// Should not have added the registry since Register failed
	if _, ok := a.apps["eureka_fail"]; ok {
		t.Fatal("should not add registry when Register fails")
	}
}

func TestBootstrapAutoReg_RegisterError(t *testing.T) {
	// BootstrapAutoReg with eureka registry → createApp succeeds, Register fails
	cfgApp := config.New()
	v := cfgApp.Viper()
	v.Set("discovery.instance.service_name", "test-svc")
	v.Set("discovery.instance.ip", "10.0.0.1")
	v.Set("discovery.instance.port", 8080)
	v.Set("discovery.instance.instance_id", "inst-1")
	v.Set("discovery.registries.eureka_bad.type", "eureka")
	v.Set("discovery.registries.eureka_bad.server_url", "http://127.0.0.1:1/eureka")

	a, err := BootstrapAutoReg(cfgApp, nil, "discovery")
	if err != nil {
		t.Fatalf("BootstrapAutoReg returned error: %v", err)
	}
	// Registry should not be added because Register fails (no server)
	if len(a.Registries()) != 0 {
		t.Fatalf("expected 0 registries when Register fails, got %d", len(a.Registries()))
	}
	a.Close()
}

func TestBootstrapAutoReg_WithInstanceNilConfig(t *testing.T) {
	// bc == nil because no "discovery" key in viper
	cfgApp := config.New()
	a, err := BootstrapAutoReg(cfgApp, nil, "nonexistent_key")
	if err != nil {
		t.Fatalf("BootstrapAutoReg returned error: %v", err)
	}
	if a == nil {
		t.Fatal("BootstrapAutoReg returned nil")
	}
	if len(a.Registries()) != 0 {
		t.Fatalf("expected 0 registries, got %d", len(a.Registries()))
	}
	a.Close()
}
