// Package nacos provides a Discovery implementation for Alibaba Nacos.
//
// Usage:
//
//	p := nacos.New(nacos.Config{
//	    ServerAddr: "127.0.0.1:8848",
//	    Namespace:  "public",
//	})
//	app := discovery.New(p)
package nacos

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/bufgot/discovery"
)

// Config holds Nacos-specific configuration.
type Config struct {
	// ServerAddr is the Nacos server address (e.g. "127.0.0.1:8848").
	ServerAddr string

	// Namespace is the Nacos namespace ID. Default "public".
	Namespace string

	// Group is the service group. Default "DEFAULT_GROUP".
	Group string

	// HeartbeatInterval is the interval between heartbeats. Default 5s.
	HeartbeatInterval time.Duration

	// CacheRefreshInterval is the interval for refreshing the local instance cache. Default 10s.
	CacheRefreshInterval time.Duration
}

// Provider implements discovery.Discovery for Nacos.
type Provider struct {
	cfg        Config
	httpClient *http.Client
	mu         sync.RWMutex

	cache         map[string][]*discovery.ServiceInstance
	registrations map[string]*discovery.ServiceInstance

	watchers   map[string][]chan []*discovery.ServiceInstance
	watchersMu sync.Mutex
}

// New creates a new Nacos Provider.
func New(cfg Config) *Provider {
	if cfg.Namespace == "" {
		cfg.Namespace = "public"
	}
	if cfg.Group == "" {
		cfg.Group = "DEFAULT_GROUP"
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 5 * time.Second
	}
	if cfg.CacheRefreshInterval <= 0 {
		cfg.CacheRefreshInterval = 10 * time.Second
	}

	log.Printf("[nacos] provider created: server=%s ns=%s group=%s",
		cfg.ServerAddr, cfg.Namespace, cfg.Group)

	p := &Provider{
		cfg:           cfg,
		httpClient:    &http.Client{Timeout: 10 * time.Second},
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
	}

	go p.refreshLoop()

	return p
}

// Name returns the provider name.
func (p *Provider) Name() string { return "nacos" }

// Register registers a service instance with Nacos.
func (p *Provider) Register(instance *discovery.ServiceInstance) error {
	if instance.Status == "" {
		instance.Status = discovery.StatusUp
	}

	params := url.Values{}
	params.Set("ip", instance.IP)
	params.Set("port", fmt.Sprintf("%d", instance.Port))
	params.Set("serviceName", instance.Name)
	params.Set("namespaceId", p.cfg.Namespace)
	params.Set("groupName", p.cfg.Group)
	params.Set("healthy", "true")
	params.Set("enable", "true")
	if instance.Metadata != nil {
		metaBytes, _ := json.Marshal(instance.Metadata)
		params.Set("metadata", string(metaBytes))
	}

	registerURL := fmt.Sprintf("http://%s/nacos/v1/ns/instance?%s", p.cfg.ServerAddr, params.Encode())

	resp, err := p.httpClient.Post(registerURL, "application/x-www-form-urlencoded", nil)
	if err != nil {
		return fmt.Errorf("nacos: register %s: %w", instance.Name, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("nacos: register returned %d: %s", resp.StatusCode, string(bodyBytes))
	}

	p.mu.Lock()
	p.registrations[instanceKey(instance)] = instance
	p.mu.Unlock()

	// Start heartbeat goroutine if TTL is set
	if instance.TTL > 0 {
		go p.heartbeatLoop(instance)
	}

	log.Printf("[nacos] registered %s/%s", instance.Name, instance.ID)
	return nil
}

// Deregister removes a service instance from Nacos.
func (p *Provider) Deregister(instance *discovery.ServiceInstance) error {
	key := instanceKey(instance)

	p.mu.Lock()
	delete(p.registrations, key)
	p.mu.Unlock()

	params := url.Values{}
	params.Set("ip", instance.IP)
	params.Set("port", fmt.Sprintf("%d", instance.Port))
	params.Set("serviceName", instance.Name)
	params.Set("namespaceId", p.cfg.Namespace)
	params.Set("groupName", p.cfg.Group)

	deregisterURL := fmt.Sprintf("http://%s/nacos/v1/ns/instance?%s", p.cfg.ServerAddr, params.Encode())

	req, err := http.NewRequest("DELETE", deregisterURL, nil)
	if err != nil {
		return fmt.Errorf("nacos: create deregister request: %w", err)
	}

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("nacos: deregister %s/%s: %w", instance.Name, instance.ID, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("nacos: deregister returned %d: %s", resp.StatusCode, string(bodyBytes))
	}

	log.Printf("[nacos] deregistered %s/%s", instance.Name, instance.ID)
	return nil
}

// Discover returns all instances for the given service name from the local cache.
func (p *Provider) Discover(serviceName string) ([]*discovery.ServiceInstance, error) {
	p.mu.RLock()
	cached, ok := p.cache[serviceName]
	p.mu.RUnlock()

	if !ok {
		instances, err := p.fetchInstances(serviceName)
		if err != nil {
			return nil, err
		}
		p.mu.Lock()
		p.cache[serviceName] = instances
		p.mu.Unlock()
		return instances, nil
	}

	return cached, nil
}

// Watch starts monitoring instance changes for the given service name.
func (p *Provider) Watch(serviceName string) (<-chan []*discovery.ServiceInstance, error) {
	ch := make(chan []*discovery.ServiceInstance, 1)

	p.watchersMu.Lock()
	p.watchers[serviceName] = append(p.watchers[serviceName], ch)
	p.watchersMu.Unlock()

	return ch, nil
}

// refreshLoop periodically fetches all watched services and updates caches/watchers.
func (p *Provider) refreshLoop() {
	ticker := time.NewTicker(p.cfg.CacheRefreshInterval)
	defer ticker.Stop()

	for range ticker.C {
		p.watchersMu.Lock()
		names := make(map[string]bool)
		for name := range p.watchers {
			names[name] = true
		}
		p.watchersMu.Unlock()

		for name := range names {
			instances, err := p.fetchInstances(name)
			if err != nil {
				log.Printf("[nacos] refresh %s failed: %v", name, err)
				continue
			}

			p.mu.Lock()
			old := p.cache[name]
			p.cache[name] = instances
			p.mu.Unlock()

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

// heartbeatLoop sends periodic heartbeats to Nacos.
func (p *Provider) heartbeatLoop(instance *discovery.ServiceInstance) {
	interval := instance.TTL / 2
	if interval < p.cfg.HeartbeatInterval {
		interval = p.cfg.HeartbeatInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	params := url.Values{}
	params.Set("ip", instance.IP)
	params.Set("port", fmt.Sprintf("%d", instance.Port))
	params.Set("serviceName", instance.Name)
	params.Set("namespaceId", p.cfg.Namespace)
	params.Set("groupName", p.cfg.Group)
	hbURL := fmt.Sprintf("http://%s/nacos/v1/ns/instance/beat?%s", p.cfg.ServerAddr, params.Encode())

	for range ticker.C {
		p.mu.RLock()
		_, exists := p.registrations[instanceKey(instance)]
		p.mu.RUnlock()
		if !exists {
			return
		}

		req, _ := http.NewRequest("PUT", hbURL, strings.NewReader(`{"beat":"{}"}`))
		req.Header.Set("Content-Type", "application/json")
		resp, err := p.httpClient.Do(req)
		if err != nil {
			log.Printf("[nacos] heartbeat %s/%s failed: %v", instance.Name, instance.ID, err)
			continue
		}
		resp.Body.Close()
	}
}

// fetchInstances queries Nacos for the current instance list of a service.
func (p *Provider) fetchInstances(serviceName string) ([]*discovery.ServiceInstance, error) {
	params := url.Values{}
	params.Set("serviceName", serviceName)
	params.Set("namespaceId", p.cfg.Namespace)
	params.Set("groupName", p.cfg.Group)
	params.Set("healthyOnly", "true")

	listURL := fmt.Sprintf("http://%s/nacos/v1/ns/instance/list?%s", p.cfg.ServerAddr, params.Encode())

	resp, err := p.httpClient.Get(listURL)
	if err != nil {
		return nil, fmt.Errorf("nacos: fetch %s: %w", serviceName, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("nacos: fetch %s returned %d: %s", serviceName, resp.StatusCode, string(bodyBytes))
	}

	var result struct {
		Hosts []struct {
			IP       string  `json:"ip"`
			Port     int     `json:"port"`
			Healthy  bool    `json:"healthy"`
			Weight   float64 `json:"weight"`
			Metadata map[string]string `json:"metadata"`
		} `json:"hosts"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("nacos: decode response: %w", err)
	}

	instances := make([]*discovery.ServiceInstance, 0, len(result.Hosts))
	for _, host := range result.Hosts {
		if !host.Healthy {
			continue
		}
		meta := host.Metadata
		if meta == nil {
			meta = make(map[string]string)
		}
		instances = append(instances, &discovery.ServiceInstance{
			ID:       fmt.Sprintf("%s:%d", host.IP, host.Port),
			Name:     serviceName,
			IP:       host.IP,
			Port:     host.Port,
			Metadata: meta,
			Status:   discovery.StatusUp,
		})
	}

	return instances, nil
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
