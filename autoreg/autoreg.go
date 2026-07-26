// Package autoreg provides auto-registration for service discovery
// integrated with the github.com/bufgot/config configuration management.
//
// BootstrapAutoReg scans the loaded config for registry entries (etcd/nacos/eureka),
// automatically registers the local service instance, starts periodic heartbeats,
// and discovers configured dependency services.
//
// When the config changes at runtime (e.g. a remote config center pushes new
// registry entries or removes existing ones), the App dynamically adds or
// removes registries, sending proper deregistration messages before closing
// stale connections.
//
// Usage:
//
//	app := config.New()
//	app.LoadLocal("local", &MyConfig{})
//	bootstrap.BootstrapRemote(app)
//
//	autoregApp, err := autoreg.BootstrapAutoReg(app, nil, "discovery")
//	defer autoregApp.Close()
package autoreg

import (
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/bufgot/config"
	"github.com/bufgot/discovery"
	"github.com/bufgot/discovery/providers/etcd"
	"github.com/bufgot/discovery/providers/eureka"
	"github.com/bufgot/discovery/providers/nacos"
)

// App manages automatic service discovery registration across multiple
// registry backends. It reacts to config changes at runtime.
type App struct {
	instance *discovery.ServiceInstance
	cfgApp   *config.App
	cfgKey   string

	mu         sync.RWMutex
	registries map[string]*RegistryEntry // current registry configs
	apps       map[string]*discovery.App // registry name -> discovery app
	deps       []string                  // current dependency list

	closed bool
}

// BootstrapAutoReg scans cfgApp.Viper() under cfgKey for registry
// configuration, registers the service instance to each enabled registry,
// starts heartbeats, discovers configured dependencies, and wires up a
// config.OnChange listener to handle dynamic registry/dependency changes.
//
// If instance is nil, the instance identity is parsed from
// cfgKey.instance in the config.
func BootstrapAutoReg(cfgApp *config.App, instance *discovery.ServiceInstance, cfgKey string) (*App, error) {
	a := &App{
		instance:    instance,
		cfgApp:      cfgApp,
		cfgKey:      cfgKey,
		registries:  make(map[string]*RegistryEntry),
		apps:        make(map[string]*discovery.App),
	}

	// Initial scan from currently loaded config
	bc := parseBootstrapConfig(cfgApp.Viper(), cfgKey)
	if bc == nil {
		log.Println("[autoreg] no discovery config found, auto-registration disabled")
		cfgApp.OnChange(func(_ any) { a.refresh() })
		return a, nil
	}

	if a.instance == nil && bc.Instance != nil {
		a.instance = bc.Instance.toDiscovery()
	}
	if a.instance == nil {
		log.Println("[autoreg] no instance config, auto-registration disabled")
		cfgApp.OnChange(func(_ any) { a.refresh() })
		return a, nil
	}

	if a.instance.ID == "" {
		a.instance.ID = fmt.Sprintf("%s:%d", a.instance.IP, a.instance.Port)
	}

	a.applyRegistries(bc.Registries)
	a.applyDependencies(bc.Dependencies)

	// Register config change listener
	cfgApp.OnChange(func(_ any) { a.refresh() })

	log.Printf("[autoreg] initialized: instance=%s/%s registries=%d deps=%d",
		a.instance.Name, a.instance.ID, len(a.apps), len(a.deps))

	return a, nil
}

// Close deregisters the service instance from all registries, stops
// heartbeats, and releases all resources.
func (a *App) Close() {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.closed {
		return
	}
	a.closed = true

	for name, app := range a.apps {
		log.Printf("[autoreg] deregistering from %s", name)
		if err := app.Deregister(a.instance); err != nil {
			log.Printf("[autoreg] deregister from %s: %v", name, err)
		}
		app.Close()
	}

	a.apps = nil
	a.registries = nil
	log.Println("[autoreg] closed")
}

// Discover returns all instances for the given service name across all
// connected registries. Results are merged and deduplicated by Instance ID.
func (a *App) Discover(serviceName string) ([]*discovery.ServiceInstance, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	seen := make(map[string]bool)
	var merged []*discovery.ServiceInstance

	for _, app := range a.apps {
		instances, err := app.Discover(serviceName)
		if err != nil {
			log.Printf("[autoreg] discover %s from one registry: %v", serviceName, err)
			continue
		}
		for _, inst := range instances {
			if !seen[inst.ID] {
				seen[inst.ID] = true
				merged = append(merged, inst)
			}
		}
	}

	return merged, nil
}

// Registries returns the list of currently active registry names.
func (a *App) Registries() []string {
	a.mu.RLock()
	defer a.mu.RUnlock()

	names := make([]string, 0, len(a.apps))
	for name := range a.apps {
		names = append(names, name)
	}
	return names
}

// refresh is called on every config change. It diffs the old vs new registry
// and dependency configuration and applies only the differences.
func (a *App) refresh() {
	bc := parseBootstrapConfig(a.cfgApp.Viper(), a.cfgKey)
	if bc == nil {
		return
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if a.closed {
		return
	}

	// Handle registries: compute add / remove / change
	newRegs := bc.Registries
	if newRegs == nil {
		newRegs = make(map[string]*RegistryEntry)
	}

	// Remove registries no longer in config
	for name := range a.registries {
		if _, ok := newRegs[name]; !ok {
			log.Printf("[autoreg] registry %s removed from config, deregistering", name)
			a.removeRegistry(name)
		}
	}

	// Add new or changed registries
	for name, reg := range newRegs {
		if !reg.IsEnabled() {
			if _, ok := a.registries[name]; ok {
				log.Printf("[autoreg] registry %s disabled, deregistering", name)
				a.removeRegistry(name)
			}
			continue
		}

		existing := a.registries[name]
		if existing != nil && reg.Equal(existing) {
			continue
		}

		// Changed or new: remove old, then add
		if existing != nil {
			log.Printf("[autoreg] registry %s config changed, reconnecting", name)
			a.removeRegistry(name)
		}

		log.Printf("[autoreg] adding registry %s (type=%s)", name, reg.Type)
		a.addRegistry(name, reg)
	}

	// Handle dependencies
	newDeps := bc.Dependencies
	if newDeps == nil {
		newDeps = []string{}
	}
	a.deps = newDeps
	if len(newDeps) > 0 {
		log.Printf("[autoreg] dependencies updated: %v", newDeps)
	}
}

// addRegistry creates a provider for the given registry, registers the
// instance, and starts heartbeats.
func (a *App) addRegistry(name string, reg *RegistryEntry) {
	app, err := reg.createApp(a.instance)
	if err != nil {
		log.Printf("[autoreg] create app for %s: %v", name, err)
		return
	}
	if err := app.Register(a.instance); err != nil {
		log.Printf("[autoreg] register to %s: %v", name, err)
		app.Close()
		return
	}

	a.registries[name] = reg
	a.apps[name] = app

	log.Printf("[autoreg] registered %s/%s to %s", a.instance.Name, a.instance.ID, name)
}

// removeRegistry deregisters the instance from the given registry and closes
// its provider.
func (a *App) removeRegistry(name string) {
	app := a.apps[name]
	if app == nil {
		return
	}

	if err := app.Deregister(a.instance); err != nil {
		log.Printf("[autoreg] deregister from %s: %v", name, err)
	}
	app.Close()

	delete(a.registries, name)
	delete(a.apps, name)
}

// applyRegistries is used during initial setup to add all registry entries.
func (a *App) applyRegistries(regs map[string]*RegistryEntry) {
	for name, reg := range regs {
		if !reg.IsEnabled() {
			continue
		}
		a.addRegistry(name, reg)
	}
}

// applyDependencies stores the initial dependency list.
func (a *App) applyDependencies(deps []string) {
	a.deps = deps
}

// RegistryEntry methods

// Equal returns true if two RegistryEntry values are semantically identical.
func (re *RegistryEntry) Equal(other *RegistryEntry) bool {
	if re.Type != other.Type {
		return false
	}
	if !strSlicesEqual(re.Endpoints, other.Endpoints) {
		return false
	}
	return re.ServerURL == other.ServerURL &&
		re.ServerAddr == other.ServerAddr &&
		re.Namespace == other.Namespace &&
		re.Group == other.Group &&
		re.Prefix == other.Prefix
}

// createApp instantiates a discovery.App for this registry.
func (re *RegistryEntry) createApp(instance *discovery.ServiceInstance) (*discovery.App, error) {
	hbInterval := re.HeartbeatInterval
	if hbInterval <= 0 {
		hbInterval = 30 * time.Second
	}

	switch re.Type {
	case "etcd":
		endpoints := re.Endpoints
		prefix := re.Prefix
		if prefix == "" {
			prefix = "/services/"
		}
		p, err := etcd.New(etcd.Config{
			Endpoints:   endpoints,
			Prefix:      prefix,
			DialTimeout: 5 * time.Second,
			TTL:         int64(hbInterval.Seconds() * 2),
		})
		if err != nil {
			return nil, fmt.Errorf("autoreg: create etcd: %w", err)
		}
		return discovery.New(p), nil

	case "nacos":
		serverAddr := re.ServerAddr
		if serverAddr == "" && len(re.Endpoints) > 0 {
			serverAddr = re.Endpoints[0]
		}
		p := nacos.New(nacos.Config{
			ServerAddr:          serverAddr,
			Namespace:           re.Namespace,
			Group:               re.Group,
			HeartbeatInterval:   hbInterval,
			CacheRefreshInterval: hbInterval,
		})
		return discovery.New(p), nil

	case "eureka":
		serverURL := re.ServerURL
		if serverURL == "" && len(re.Endpoints) > 0 {
			serverURL = re.Endpoints[0]
		}
		p := eureka.New(eureka.Config{
			ServerURL:           serverURL,
			AppName:             instance.Name,
			HeartbeatInterval:   hbInterval,
			CacheRefreshInterval: hbInterval,
		})
		return discovery.New(p), nil

	default:
		return nil, fmt.Errorf("autoreg: unsupported registry type %q", re.Type)
	}
}

func strSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
