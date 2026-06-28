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
	"encoding/json"
	"encoding/xml"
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

// Provider implements discovery.Discovery for Eureka.
type Provider struct {
	cfg        Config
	httpClient *http.Client
	mu         sync.RWMutex

	// Cached instance lists, keyed by service name (app ID in Eureka terms).
	cache map[string][]*discovery.ServiceInstance

	// Active registrations track which instances are registered so we can send heartbeats.
	registrations map[string]*discovery.ServiceInstance

	// Watcher channels, keyed by service name.
	watchers   map[string][]chan []*discovery.ServiceInstance
	watchersMu sync.Mutex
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

	p := &Provider{
		cfg:           cfg,
		httpClient:    &http.Client{Timeout: 10 * time.Second},
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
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

	body := p.buildRegistrationXML(instance)
	url := fmt.Sprintf("%s/apps/%s", p.cfg.ServerURL, instance.Name)

	req, err := http.NewRequest("POST", url, strings.NewReader(body))
	if err != nil {
		return fmt.Errorf("eureka: create register request: %w", err)
	}
	req.Header.Set("Content-Type", "application/xml")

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

	// Start heartbeat goroutine if TTL is set
	if instance.TTL > 0 {
		go p.heartbeatLoop(instance)
	}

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
// Results are served from the local cache.
func (p *Provider) Discover(serviceName string) ([]*discovery.ServiceInstance, error) {
	p.mu.RLock()
	cached, ok := p.cache[serviceName]
	p.mu.RUnlock()

	if !ok {
		// Cold start: fetch from Eureka immediately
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
			old := p.cache[name]
			p.cache[name] = instances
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
	ticker := time.NewTicker(instance.TTL / 2)
	defer ticker.Stop()

	for range ticker.C {
		p.mu.RLock()
		_, exists := p.registrations[instanceKey(instance)]
		p.mu.RUnlock()
		if !exists {
			return // Deregistered, stop heartbeat
		}

		url := fmt.Sprintf("%s/apps/%s/%s", p.cfg.ServerURL, instance.Name, instance.ID)
		req, _ := http.NewRequest("PUT", url, nil)
		resp, err := p.httpClient.Do(req)
		if err != nil {
			log.Printf("[eureka] heartbeat %s/%s failed: %v", instance.Name, instance.ID, err)
			continue
		}
		resp.Body.Close()

		if resp.StatusCode == http.StatusNotFound {
			// Instance not found, re-register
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
					Value int  `json:"$"`
					Label string `json:"@enabled"`
				} `json:"port"`
				Status     string            `json:"status"`
				Metadata   map[string]string `json:"metadata"`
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
		meta := inst.Metadata
		if meta == nil {
			meta = make(map[string]string)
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

// buildRegistrationXML builds the Eureka registration XML body.
func (p *Provider) buildRegistrationXML(instance *discovery.ServiceInstance) string {
	type port struct {
		XMLName xml.Name `xml:"port"`
		Value   int      `xml:",chardata"`
		Enabled string   `xml:"enabled,attr"`
	}

	type dataCenterInfo struct {
		XMLName xml.Name `xml:"dataCenterInfo"`
		Class   string   `xml:"class,attr"`
		Name    string   `xml:"name"`
	}

	type instanceXML struct {
		XMLName      xml.Name       `xml:"instance"`
		InstanceID   string         `xml:"instanceId"`
		HostName     string         `xml:"hostName"`
		App          string         `xml:"app"`
		IPAddr       string         `xml:"ipAddr"`
		Port         port           `xml:"port"`
		SecurePort   port           `xml:"securePort"`
		Status       string         `xml:"status"`
		DataCenter   dataCenterInfo `xml:"dataCenterInfo"`
	}

	i := instanceXML{
		InstanceID: instance.ID,
		HostName:   instance.IP,
		App:        instance.Name,
		IPAddr:     instance.IP,
		Port:       port{Value: instance.Port, Enabled: "true"},
		SecurePort: port{Value: 0, Enabled: "false"},
		Status:     instance.Status,
		DataCenter: dataCenterInfo{
			Class: "com.netflix.appinfo.InstanceInfo$DefaultDataCenterInfo",
			Name:  "MyOwn",
		},
	}

	b, _ := xml.MarshalIndent(i, "", "  ")
	return string(b)
}

// heartbeatLoopContinue is unused — the main heartbeatLoop is above (go vet will flag if we keep this).
// Kept for clarity: the heartbeat loop already handles re-registration.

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
