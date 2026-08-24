// Package eureka provides a Discovery implementation for Netflix Eureka.
//
// Usage:
//
//	p := eureka.New(eureka.Config{
//	    ServerURL: "http://localhost:8761/eureka",
//	    AppName:   "my-service",
//	})
//	app := discovery.New(p)
package eureka

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/bufgot/discovery"
)

// Config holds Eureka-specific configuration.
type Config struct {
	// ServerURL is the Eureka server base URL (e.g. "http://localhost:8761/eureka").
	ServerURL string

	// AppName is the application name used as the Eureka app ID.
	AppName string

	// HeartbeatInterval is the interval between heartbeats. Default 30s.
	HeartbeatInterval time.Duration

	// CacheRefreshInterval is the interval for refreshing the local instance cache. Default 30s.
	CacheRefreshInterval time.Duration
}

// cacheEntry holds a cached instance list plus the time it was fetched, so
// Discover can serve fresh-enough data without permanently pinning stale
// results. Without a refresh window, a single cold-start fetch would pin the
// list forever (Eureka's own response cache can lag ~30s, so an immediately
// cached empty/old list would never reflect later registrations).
type cacheEntry struct {
	instances []*discovery.ServiceInstance
	fetchedAt time.Time
}

// Provider implements discovery.Discovery for Eureka.
type Provider struct {
	cfg        Config
	httpClient *http.Client
	mu         sync.RWMutex

	// Cached instance lists, keyed by service name (app ID in Eureka terms).
	cache map[string]*cacheEntry

	// Active registrations track which instances are registered so we can send heartbeats.
	registrations map[string]*discovery.ServiceInstance

	// Watcher channels, keyed by service name.
	watchers   map[string][]chan []*discovery.ServiceInstance
	watchersMu sync.Mutex

	ctx    context.Context
	cancel context.CancelFunc
}

// New creates a new Eureka Provider.
func New(cfg Config) *Provider {
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 30 * time.Second
	}
	if cfg.CacheRefreshInterval <= 0 {
		cfg.CacheRefreshInterval = 30 * time.Second
	}
	cfg.ServerURL = strings.TrimRight(cfg.ServerURL, "/")

	log.Printf("[eureka] provider created: server=%s app=%s", cfg.ServerURL, cfg.AppName)

	ctx, cancel := context.WithCancel(context.Background())

	p := &Provider{
		cfg:           cfg,
		httpClient:    &http.Client{Timeout: 10 * time.Second},
		cache:         make(map[string]*cacheEntry),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
		ctx:           ctx,
		cancel:        cancel,
	}

	// Start cache refresh loop
	go p.refreshLoop()

	return p
}

// Name returns the provider name.
func (p *Provider) Name() string { return "eureka" }

// Register registers a service instance with Eureka.
// If TTL > 0, a heartbeat goroutine is started.
func (p *Provider) Register(instance *discovery.ServiceInstance) error {
	if instance.Status == "" {
		instance.Status = discovery.StatusUp
	}

	body, err := json.Marshal(p.buildRegistrationJSON(instance))
	if err != nil {
		return fmt.Errorf("eureka: marshal instance: %w", err)
	}
	url := fmt.Sprintf("%s/apps/%s", p.cfg.ServerURL, instance.Name)

	req, err := http.NewRequest("POST", url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("eureka: create register request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("eureka: register %s: %w", instance.Name, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("eureka: register returned %d: %s", resp.StatusCode, string(bodyBytes))
	}

	p.mu.Lock()
	p.registrations[instanceKey(instance)] = instance
	p.mu.Unlock()

	// Always start heartbeat goroutine
	go p.heartbeatLoop(instance)

	log.Printf("[eureka] registered %s/%s", instance.Name, instance.ID)
	return nil
}

// Deregister removes a service instance from Eureka.
func (p *Provider) Deregister(instance *discovery.ServiceInstance) error {
	key := instanceKey(instance)

	p.mu.Lock()
	delete(p.registrations, key)
	p.mu.Unlock()

	url := fmt.Sprintf("%s/apps/%s/%s", p.cfg.ServerURL, instance.Name, instance.ID)

	req, err := http.NewRequest("DELETE", url, nil)
	if err != nil {
		return fmt.Errorf("eureka: create deregister request: %w", err)
	}

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("eureka: deregister %s/%s: %w", instance.Name, instance.ID, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("eureka: deregister returned %d: %s", resp.StatusCode, string(bodyBytes))
	}

	log.Printf("[eureka] deregistered %s/%s", instance.Name, instance.ID)
	return nil
}

// Discover returns all instances for the given service name.
// Results are served from the local cache; cached entries expire after
// CacheRefreshInterval so later registrations eventually become visible.
func (p *Provider) Discover(serviceName string) ([]*discovery.ServiceInstance, error) {
	p.mu.RLock()
	entry, ok := p.cache[serviceName]
	p.mu.RUnlock()

	// Cold start, or the cached list is stale: fetch from Eureka again.
	if !ok || time.Since(entry.fetchedAt) > p.cfg.CacheRefreshInterval {
		instances, err := p.fetchInstances(serviceName)
		if err != nil {
			// Keep serving the previous list if a refresh fails.
			if ok {
				return entry.instances, nil
			}
			return nil, err
		}
		p.mu.Lock()
		p.cache[serviceName] = &cacheEntry{instances: instances, fetchedAt: time.Now()}
		p.mu.Unlock()
		return instances, nil
	}

	return entry.instances, nil
}

// Watch starts monitoring instance changes for the given service name.
func (p *Provider) Watch(serviceName string) (<-chan []*discovery.ServiceInstance, error) {
	ch := make(chan []*discovery.ServiceInstance, 1)

	p.watchersMu.Lock()
	p.watchers[serviceName] = append(p.watchers[serviceName], ch)
	p.watchersMu.Unlock()

	return ch, nil
}

// Close shuts down the provider, stops background goroutines,
// closes all watcher channels, and releases all resources.
func (p *Provider) Close() {
	p.cancel()

	p.watchersMu.Lock()
	for _, chs := range p.watchers {
		for _, ch := range chs {
			close(ch)
		}
	}
	p.watchers = nil
	p.watchersMu.Unlock()

	log.Println("[eureka] provider closed")
}

// refreshLoop periodically fetches all watched services and updates caches/watchers.
func (p *Provider) refreshLoop() {
	ticker := time.NewTicker(p.cfg.CacheRefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
		}
		p.watchersMu.Lock()
		// Collect all unique service names being watched
		names := make(map[string]bool)
		for name := range p.watchers {
			names[name] = true
		}
		p.watchersMu.Unlock()

		for name := range names {
			instances, err := p.fetchInstances(name)
			if err != nil {
				log.Printf("[eureka] refresh %s failed: %v", name, err)
				continue
			}

			p.mu.Lock()
			var old []*discovery.ServiceInstance
			if e, ok := p.cache[name]; ok {
				old = e.instances
			}
			p.cache[name] = &cacheEntry{instances: instances, fetchedAt: time.Now()}
			p.mu.Unlock()

			// Notify watchers only if instances changed
			if !instancesEqual(old, instances) {
				p.watchersMu.Lock()
				for _, ch := range p.watchers[name] {
					select {
					case ch <- instances:
					default:
					}
				}
				p.watchersMu.Unlock()
			}
		}
	}
}

// heartbeatLoop sends periodic heartbeats to Eureka.
func (p *Provider) heartbeatLoop(instance *discovery.ServiceInstance) {
	interval := instance.TTL / 2
	if interval <= 0 {
		interval = p.cfg.HeartbeatInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
		}

		p.mu.RLock()
		_, exists := p.registrations[instanceKey(instance)]
		p.mu.RUnlock()
		if !exists {
			return // Deregistered, stop heartbeat
		}

		// Eureka renew/heartbeat: PUT /apps/{app}/{id}?status=UP
		url := fmt.Sprintf("%s/apps/%s/%s?status=UP", p.cfg.ServerURL, instance.Name, instance.ID)
		req, _ := http.NewRequest("PUT", url, nil)
		resp, err := p.httpClient.Do(req)
		if err != nil {
			log.Printf("[eureka] heartbeat %s/%s failed: %v", instance.Name, instance.ID, err)
			continue
		}
		resp.Body.Close()

		if resp.StatusCode == http.StatusNotFound {
			log.Printf("[eureka] heartbeat %s/%s returned 404, re-registering", instance.Name, instance.ID)
			if err := p.Register(instance); err != nil {
				log.Printf("[eureka] re-register %s/%s failed: %v", instance.Name, instance.ID, err)
			}
		}
	}
}

// fetchInstances queries Eureka for the current instance list of a service.
func (p *Provider) fetchInstances(serviceName string) ([]*discovery.ServiceInstance, error) {
	url := fmt.Sprintf("%s/apps/%s", p.cfg.ServerURL, serviceName)

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("eureka: create fetch request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("eureka: fetch %s: %w", serviceName, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("eureka: fetch %s returned %d: %s", serviceName, resp.StatusCode, string(bodyBytes))
	}

	// Parse Eureka JSON response
	var result struct {
		Application struct {
			Name     string `json:"name"`
			Instance []struct {
				InstanceID string `json:"instanceId"`
				HostName   string `json:"hostName"`
				IPAddr     string `json:"ipAddr"`
				Port       struct {
					Value int `json:"$"`
				} `json:"port"`
				Status string `json:"status"`
				// Eureka may serialize metadata as an object
				// (e.g. {"@class":"java.util.Collections$EmptyMap"}) rather than
				// a flat string map, so decode loosely.
				Metadata map[string]interface{} `json:"metadata"`
			} `json:"instance"`
		} `json:"application"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("eureka: decode response: %w", err)
	}

	instances := make([]*discovery.ServiceInstance, 0, len(result.Application.Instance))
	for _, inst := range result.Application.Instance {
		if inst.Status != "UP" {
			continue
		}
		meta := make(map[string]string)
		for k, v := range inst.Metadata {
			if s, ok := v.(string); ok {
				meta[k] = s
			}
		}
		instances = append(instances, &discovery.ServiceInstance{
			ID:       inst.InstanceID,
			Name:     serviceName,
			IP:       inst.IPAddr,
			Port:     inst.Port.Value,
			Metadata: meta,
			Status:   inst.Status,
		})
	}

	return instances, nil
}

// buildRegistrationJSON builds the Eureka registration JSON body.
//
// A real Eureka server (Spring Cloud Netflix) requires:
//   - the payload wrapped in an outer "instance" object;
//   - the instance to carry a polymorphic dataCenterInfo with the "@class"
//     discriminator (e.g. com.netflix.appinfo.InstanceInfo$DefaultDataCenterInfo
//     with name "MyOwn" for non-AWS data centers).
//
// Without these the server rejects the registration (typically 400).
func (p *Provider) buildRegistrationJSON(instance *discovery.ServiceInstance) interface{} {
	app := instance.Name
	if app == "" {
		app = p.cfg.AppName
	}

	// Lease: renewal interval follows the configured heartbeat interval,
	// duration is 3x so the lease survives a few missed heartbeats.
	renewal := 30
	if instance.TTL > 0 {
		renewal = int(instance.TTL.Seconds())
	}
	duration := renewal * 3
	if duration < 90 {
		duration = 90
	}

	meta := instance.Metadata
	if meta == nil {
		meta = map[string]string{}
	}

	return map[string]interface{}{
		"instance": map[string]interface{}{
			"instanceId": instance.ID,
			"hostName":   instance.IP,
			"app":        app,
			"ipAddr":     instance.IP,
			"vipAddress": app,
			"port": map[string]interface{}{
				"$":        fmt.Sprintf("%d", instance.Port),
				"@enabled": fmt.Sprintf("%t", instance.Port > 0),
			},
			"securePort": map[string]interface{}{
				"$":        "443",
				"@enabled": "false",
			},
			"status": instance.Status,
			"dataCenterInfo": map[string]interface{}{
				"@class": "com.netflix.appinfo.InstanceInfo$DefaultDataCenterInfo",
				"name":   "MyOwn",
			},
			"leaseInfo": map[string]interface{}{
				"renewalIntervalInSecs": renewal,
				"durationInSecs":        duration,
			},
			"metadata": meta,
		},
	}
}

// instanceKey returns a unique key for an instance.
func instanceKey(instance *discovery.ServiceInstance) string {
	if instance.ID != "" {
		return instance.ID
	}
	return fmt.Sprintf("%s:%d", instance.IP, instance.Port)
}

// instancesEqual compares two instance slices for equality.
func instancesEqual(a, b []*discovery.ServiceInstance) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID || a[i].IP != b[i].IP || a[i].Port != b[i].Port || a[i].Status != b[i].Status {
			return false
		}
	}
	return true
}

// Ensure interface implementation
var _ discovery.Discovery = (*Provider)(nil)
