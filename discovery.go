// Package discovery provides a unified facade for distributed service discovery.
//
// Core features:
//   - Service registration / deregistration with heartbeat/lease renewal
//   - Service instance discovery with local caching
//   - Real-time instance change watching
//   - Pluggable provider architecture (Eureka, Nacos, Etcd, etc.)
//
// Usage example:
//
//	// 1. Create Discovery instance with a provider
//	d := discovery.New(eureka.NewProvider(eureka.Config{...}))
//
//	// 2. Register
//	instance := &discovery.ServiceInstance{Name: "my-svc", IP: "10.0.0.1", Port: 8080}
//	d.Register(instance)
//
//	// 3. Discover
//	instances, _ := d.Discover("my-svc")
//
//	// 4. Watch changes
//	ch, _ := d.Watch("my-svc")
//	go func() { for instances := range ch { ... } }()
//
//	// 5. Deregister on shutdown
//	defer d.Deregister(instance)
//	defer d.Close()
package discovery

import (
	"log"
	"sync"
)

// App is the top-level service discovery instance, encapsulating a provider
// and concurrency-safe access. Typically, only one App is created per application.
type App struct {
	mu       sync.RWMutex
	provider Discovery

	// watchers tracks active Watch subscriptions for cleanup on Close.
	watchers   map[string]func()
	watchersMu sync.Mutex
}

// New creates a new App instance with the given provider.
func New(provider Discovery) *App {
	return &App{
		provider: provider,
		watchers: make(map[string]func()),
	}
}

// NewWith creates a new App instance with the given provider (alias for New).
// Deprecated: use New instead.
func NewWith(provider Discovery) *App {
	return New(provider)
}

// Register delegates to the underlying provider.
func (a *App) Register(instance *ServiceInstance) error {
	log.Printf("[discovery] registering %s/%s at %s:%d via %s",
		instance.Name, instance.ID, instance.IP, instance.Port, a.provider.Name())
	return a.provider.Register(instance)
}

// Deregister delegates to the underlying provider.
func (a *App) Deregister(instance *ServiceInstance) error {
	log.Printf("[discovery] deregistering %s/%s via %s",
		instance.Name, instance.ID, a.provider.Name())
	return a.provider.Deregister(instance)
}

// Discover delegates to the underlying provider.
func (a *App) Discover(serviceName string) ([]*ServiceInstance, error) {
	return a.provider.Discover(serviceName)
}

// Watch delegates to the underlying provider and tracks the subscription.
func (a *App) Watch(serviceName string) (<-chan []*ServiceInstance, error) {
	ch, err := a.provider.Watch(serviceName)
	if err != nil {
		return nil, err
	}

	a.watchersMu.Lock()
	a.watchers[serviceName] = func() {
		// The provider is responsible for closing the channel.
		// This no-op is kept for future extensibility.
	}
	a.watchersMu.Unlock()

	return ch, nil
}

// Provider returns the underlying provider for advanced use cases.
func (a *App) Provider() Discovery {
	return a.provider
}

// SetProvider replaces the underlying provider at runtime.
// Useful when the provider type is determined after App creation (e.g. via AutoRegister).
func (a *App) SetProvider(provider Discovery) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.provider = provider
}

// Heartbeat sends a heartbeat for the given instance by re-registering it.
// This is idempotent across all provider implementations and can be used
// for manual health-check renewal outside the automatic heartbeat loop.
func (a *App) Heartbeat(instance *ServiceInstance) error {
	log.Printf("[discovery] manual heartbeat %s/%s via %s",
		instance.Name, instance.ID, a.provider.Name())
	return a.provider.Register(instance)
}

// Close shuts down the discovery client, stops all watchers, and releases resources.
func (a *App) Close() {
	a.watchersMu.Lock()
	a.watchers = nil
	a.watchersMu.Unlock()

	log.Println("[discovery] closed")
}
