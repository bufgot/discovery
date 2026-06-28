// Package discovery provides a unified facade for distributed service discovery.
//
// This file contains the auto-registration integration: DiscoveryConfig struct
// and AutoRegister function that automatically creates the appropriate provider
// based on configuration type, registers the service instance, starts heartbeat,
// and returns a shutdown function for graceful deregistration.
package discovery

import (
	"fmt"
	"log"
	"time"

	"github.com/bufgot/discovery/providers/etcd"
	"github.com/bufgot/discovery/providers/eureka"
	"github.com/bufgot/discovery/providers/nacos"
)

// DiscoveryConfig holds all parameters needed for auto-registration.
// It is designed to be embedded in a business application's config struct,
// loaded from a config center (e.g. the github.com/bufgot/config project),
// and passed to AutoRegister for one-shot service registration setup.
type DiscoveryConfig struct {
	// Type specifies the registry type: "eureka", "nacos", or "etcd".
	// AutoRegister selects the corresponding Provider based on this field.
	Type string `mapstructure:"type" json:"type" yaml:"type"`

	// Endpoints is the list of registry server addresses.
	// Used by etcd (e.g. ["localhost:2379"]) and nacos (first element as server address).
	Endpoints []string `mapstructure:"endpoints" json:"endpoints" yaml:"endpoints"`

	// ServerURL is the Eureka server base URL (e.g. "http://localhost:8761/eureka").
	ServerURL string `mapstructure:"server_url" json:"server_url" yaml:"server_url"`

	// Namespace is the namespace identifier. Used by Nacos (namespace ID) and
	// can serve as additional scoping for other providers.
	Namespace string `mapstructure:"namespace" json:"namespace" yaml:"namespace"`

	// Group is the service group name. Primarily used by Nacos.
	Group string `mapstructure:"group" json:"group" yaml:"group"`

	// Prefix is the key prefix for service registration in Etcd (e.g. "/services/").
	Prefix string `mapstructure:"prefix" json:"prefix" yaml:"prefix"`

	// HeartbeatInterval is the interval (in seconds) between heartbeat renewals.
	// Internally mapped to TTL = HeartbeatInterval * 2 so that the provider's
	// heartbeat ticker fires at this cadence.
	// Default 30s when <= 0.
	HeartbeatInterval time.Duration `mapstructure:"heartbeat_interval" json:"heartbeat_interval" yaml:"heartbeat_interval"`

	// Enabled controls whether auto-registration is activated.
	// When false, AutoRegister returns nil without error, allowing the
	// application to run without service registration.
	Enabled bool `mapstructure:"enabled" json:"enabled" yaml:"enabled"`

	// --- Embedded service instance fields ---
	// These fields form the ServiceInstance that will be registered.

	// ServiceName is the logical service name (e.g. "order-service").
	ServiceName string `mapstructure:"service_name" json:"service_name" yaml:"service_name"`

	// InstanceID is the unique identifier of this instance.
	// If empty, defaults to "<IP>:<Port>".
	InstanceID string `mapstructure:"instance_id" json:"instance_id" yaml:"instance_id"`

	// IP is the host address of this instance.
	IP string `mapstructure:"ip" json:"ip" yaml:"ip"`

	// Port is the listening port of this instance.
	Port int `mapstructure:"port" json:"port" yaml:"port"`

	// Metadata holds arbitrary key-value pairs (version, zone, region, etc.).
	Metadata map[string]string `mapstructure:"metadata" json:"metadata" yaml:"metadata"`
}

// AutoRegister creates a Discovery App, selects the appropriate provider based on
// cfg.Type, registers the service instance, and starts heartbeat renewal.
//
// It returns:
//   - app: the initialized Discovery App (may be nil if cfg is nil or disabled)
//   - shutdown: a function that gracefully deregisters the instance and closes the App.
//     Call this in your application's graceful shutdown handler.
//   - err: any error during provider creation or registration
//
// Usage with the config project:
//
//	// Load config from config center
//	cfg := config.New()
//	cfg.LoadLocal(&myAppConfig{})
//
//	// Auto-register to the configured registry
//	app, shutdown, err := discovery.AutoRegister(&myAppConfig.Discovery)
//	if err != nil { log.Fatal(err) }
//	defer shutdown()
//
//	// App is now registered; use app.Discover / app.Watch as needed.
func AutoRegister(cfg *DiscoveryConfig) (*App, func(), error) {
	if cfg == nil || !cfg.Enabled {
		log.Println("[discovery] auto-registration disabled or no config")
		return nil, func() {}, nil
	}

	if cfg.Type == "" {
		return nil, nil, fmt.Errorf("discovery: Type is required in DiscoveryConfig")
	}

	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 30 * time.Second
	}

	// Build ServiceInstance from config fields
	instance := &ServiceInstance{
		ID:       cfg.InstanceID,
		Name:     cfg.ServiceName,
		IP:       cfg.IP,
		Port:     cfg.Port,
		Metadata: cfg.Metadata,
		Status:   StatusUp,
		// TTL = 2 * HeartbeatInterval so the provider's heartbeat ticker
		// (which fires at TTL/2) matches the desired HeartbeatInterval.
		TTL: cfg.HeartbeatInterval * 2,
	}

	if instance.ID == "" {
		instance.ID = fmt.Sprintf("%s:%d", instance.IP, instance.Port)
	}

	provider, err := createProvider(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("discovery: create provider: %w", err)
	}

	app := New(provider)

	if err := app.Register(instance); err != nil {
		return nil, nil, fmt.Errorf("discovery: register %s/%s: %w", instance.Name, instance.ID, err)
	}

	log.Printf("[discovery] auto-registered %s/%s via %s (heartbeat every %s)",
		instance.Name, instance.ID, cfg.Type, cfg.HeartbeatInterval)

	shutdown := func() {
		log.Printf("[discovery] shutting down %s/%s", instance.Name, instance.ID)
		if err := app.Deregister(instance); err != nil {
			log.Printf("[discovery] deregister %s/%s: %v", instance.Name, instance.ID, err)
		}
		app.Close()
	}

	return app, shutdown, nil
}

// createProvider instantiates the appropriate Provider based on cfg.Type.
func createProvider(cfg *DiscoveryConfig) (Discovery, error) {
	switch cfg.Type {
	case "eureka":
		return createEurekaProvider(cfg), nil
	case "nacos":
		return createNacosProvider(cfg), nil
	case "etcd":
		return createEtcdProvider(cfg)
	default:
		return nil, fmt.Errorf("discovery: unsupported registry type: %s (supported: eureka, nacos, etcd)", cfg.Type)
	}
}

func createEurekaProvider(cfg *DiscoveryConfig) *eureka.Provider {
	serverURL := cfg.ServerURL
	if serverURL == "" && len(cfg.Endpoints) > 0 {
		serverURL = cfg.Endpoints[0]
	}

	return eureka.New(eureka.Config{
		ServerURL:           serverURL,
		AppName:             cfg.ServiceName,
		HeartbeatInterval:   cfg.HeartbeatInterval,
		CacheRefreshInterval: cfg.HeartbeatInterval,
	})
}

func createNacosProvider(cfg *DiscoveryConfig) *nacos.Provider {
	serverAddr := ""
	if len(cfg.Endpoints) > 0 {
		serverAddr = cfg.Endpoints[0]
	}

	return nacos.New(nacos.Config{
		ServerAddr:          serverAddr,
		Namespace:           cfg.Namespace,
		Group:               cfg.Group,
		HeartbeatInterval:   cfg.HeartbeatInterval,
		CacheRefreshInterval: cfg.HeartbeatInterval,
	})
}

func createEtcdProvider(cfg *DiscoveryConfig) (*etcd.Provider, error) {
	endpoints := cfg.Endpoints
	prefix := cfg.Prefix
	if prefix == "" {
		prefix = "/services/"
	}

	return etcd.New(etcd.Config{
		Endpoints:   endpoints,
		Prefix:      prefix,
		DialTimeout: 5 * time.Second,
		TTL:         int64(cfg.HeartbeatInterval.Seconds() * 2),
	})
}
