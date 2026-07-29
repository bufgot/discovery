// Package nacos provides a Discovery implementation for Alibaba Nacos 3.x.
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
	"context"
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

	// Username for Nacos auth. Required when auth is enabled.
	Username string

	// Password for Nacos auth. Required when auth is enabled.
	Password string

	// HeartbeatInterval is the interval between heartbeats. Default 5s.
	HeartbeatInterval time.Duration

	// CacheRefreshInterval is the interval for refreshing the local instance cache. Default 10s.
	CacheRefreshInterval time.Duration
}

// Provider implements discovery.Discovery for Nacos 3.x.
type Provider struct {
	cfg         Config
	httpClient  *http.Client
	accessToken string
	mu          sync.RWMutex

	cache         map[string][]*discovery.ServiceInstance
	registrations map[string]*discovery.ServiceInstance

	watchers   map[string][]chan []*discovery.ServiceInstance
	watchersMu sync.Mutex

	ctx    context.Context
	cancel context.CancelFunc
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

	ctx, cancel := context.WithCancel(context.Background())

	p := &Provider{
		cfg:           cfg,
		httpClient:    &http.Client{Timeout: 10 * time.Second},
		cache:         make(map[string][]*discovery.ServiceInstance),
		registrations: make(map[string]*discovery.ServiceInstance),
		watchers:      make(map[string][]chan []*discovery.ServiceInstance),
		ctx:           ctx,
		cancel:        cancel,
	}

	// Login if credentials provided
	if cfg.Username != "" && cfg.Password != "" {
		token, err := p.login(cfg.Username, cfg.Password)
		if err != nil {
			log.Printf("[nacos] login failed: %v", err)
		} else {
			p.accessToken = token
			log.Printf("[nacos] login succeeded")
		}
	}

	go p.refreshLoop()

	return p
}

// Name returns the provider name.
func (p *Provider) Name() string { return "nacos" }

// login authenticates with Nacos and returns an access token.
func (p *Provider) login(username, password string) (string, error) {
	loginURL := fmt.Sprintf("http://%s/nacos/v3/auth/user/login", p.cfg.ServerAddr)

	form := url.Values{}
	form.Set("username", username)
	form.Set("password", password)

	resp, err := p.httpClient.Post(loginURL, "application/x-www-form-urlencoded", strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("login request: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	var loginResp struct {
		AccessToken  string `json:"accessToken"`
		TokenTtl     int    `json:"tokenTtl"`
		GlobalAdmin  bool   `json:"globalAdmin"`
		Username     string `json:"username"`
	}
	if err := json.Unmarshal(body, &loginResp); err != nil {
		return "", fmt.Errorf("decode login response: %w", err)
	}
	if loginResp.AccessToken == "" {
		return "", fmt.Errorf("login failed: no accessToken in response: %s", string(body))
	}
	return loginResp.AccessToken, nil
}

// setAuthHeader adds the accessToken query parameter to the request URL.
func (p *Provider) setAuthHeader(req *http.Request) {
	if p.accessToken != "" {
		q := req.URL.Query()
		q.Set("accessToken", p.accessToken)
		req.URL.RawQuery = q.Encode()
	}
}

// Register registers a service instance with Nacos 3.x via POST /nacos/v3/client/ns/instance.
func (p *Provider) Register(instance *discovery.ServiceInstance) error {
	if instance.Status == "" {
		instance.Status = discovery.StatusUp
	}

	form := p.buildInstanceForm(instance)
	registerURL := fmt.Sprintf("http://%s/nacos/v3/client/ns/instance", p.cfg.ServerAddr)

	req, err := http.NewRequest("POST", registerURL, strings.NewReader(form.Encode()))
	if err != nil {
		return fmt.Errorf("nacos: create register request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	p.setAuthHeader(req)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("nacos: register %s: %w", instance.Name, err)
	}
	defer resp.Body.Close()

	if err := p.checkAPIResponse(resp, "register"); err != nil {
		return fmt.Errorf("nacos: register %s: %w", instance.Name, err)
	}

	p.mu.Lock()
	p.registrations[instanceKey(instance)] = instance
	p.mu.Unlock()

	// Always start heartbeat goroutine
	go p.heartbeatLoop(instance)

	log.Printf("[nacos] registered %s/%s", instance.Name, instance.ID)
	return nil
}

// Deregister removes a service instance from Nacos 3.x via DELETE /nacos/v3/client/ns/instance.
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

	deregisterURL := fmt.Sprintf("http://%s/nacos/v3/client/ns/instance?%s", p.cfg.ServerAddr, params.Encode())

	req, err := http.NewRequest("DELETE", deregisterURL, nil)
	if err != nil {
		return fmt.Errorf("nacos: create deregister request: %w", err)
	}
	p.setAuthHeader(req)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("nacos: deregister %s/%s: %w", instance.Name, instance.ID, err)
	}
	defer resp.Body.Close()

	if err := p.checkAPIResponse(resp, "deregister"); err != nil {
		return fmt.Errorf("nacos: deregister %s/%s: %w", instance.Name, instance.ID, err)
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
		// Only cache non-empty results so retries can re-fetch
		if len(instances) > 0 {
			p.mu.Lock()
			p.cache[serviceName] = instances
			p.mu.Unlock()
		}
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

	log.Println("[nacos] provider closed")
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

// heartbeatLoop sends periodic heartbeats to Nacos 3.x via POST with heartBeat=true.
func (p *Provider) heartbeatLoop(instance *discovery.ServiceInstance) {
	interval := instance.TTL / 2
	if interval <= 0 {
		interval = p.cfg.HeartbeatInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	hbURL := fmt.Sprintf("http://%s/nacos/v3/client/ns/instance", p.cfg.ServerAddr)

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
			return
		}

		form := p.buildInstanceForm(instance)
		form.Set("heartBeat", "true")

		req, err := http.NewRequest("POST", hbURL, strings.NewReader(form.Encode()))
		if err != nil {
			log.Printf("[nacos] create heartbeat request: %v", err)
			continue
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		p.setAuthHeader(req)

		resp, err := p.httpClient.Do(req)
		if err != nil {
			log.Printf("[nacos] heartbeat %s/%s failed: %v", instance.Name, instance.ID, err)
			continue
		}
		bodyBytes, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		// Check if instance expired (error code 21003)
		if resp.StatusCode == http.StatusOK {
			var apiResp apiResponse
			if json.Unmarshal(bodyBytes, &apiResp) == nil && apiResp.Code == 21003 {
				log.Printf("[nacos] heartbeat %s/%s returned 21003 (expired), re-registering", instance.Name, instance.ID)
				if err := p.Register(instance); err != nil {
					log.Printf("[nacos] re-register %s/%s failed: %v", instance.Name, instance.ID, err)
				}
			}
		}
	}
}

// fetchInstances queries Nacos 3.x for the current instance list via GET /nacos/v3/client/ns/instance/list.
func (p *Provider) fetchInstances(serviceName string) ([]*discovery.ServiceInstance, error) {
	params := url.Values{}
	params.Set("serviceName", serviceName)
	params.Set("namespaceId", p.cfg.Namespace)
	params.Set("groupName", p.cfg.Group)

	listURL := fmt.Sprintf("http://%s/nacos/v3/client/ns/instance/list?%s", p.cfg.ServerAddr, params.Encode())

	req, err := http.NewRequest("GET", listURL, nil)
	if err != nil {
		return nil, fmt.Errorf("nacos: create fetch request: %w", err)
	}
	p.setAuthHeader(req)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("nacos: fetch %s: %w", serviceName, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("nacos: fetch %s returned %d: %s", serviceName, resp.StatusCode, string(bodyBytes))
	}

	// Nacos 3.x response: {"code":0,"message":"success","data":[...]}
	var apiResp struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&apiResp); err != nil {
		return nil, fmt.Errorf("nacos: decode response: %w", err)
	}

	if apiResp.Code != 0 {
		return nil, fmt.Errorf("nacos: fetch %s returned code=%d: %s", serviceName, apiResp.Code, apiResp.Message)
	}

	var hosts []struct {
		IP       string            `json:"ip"`
		Port     int               `json:"port"`
		Healthy  bool              `json:"healthy"`
		Weight   float64           `json:"weight"`
		Metadata map[string]string `json:"metadata"`
	}
	if err := json.Unmarshal(apiResp.Data, &hosts); err != nil {
		return nil, fmt.Errorf("nacos: decode instances: %w", err)
	}

	instances := make([]*discovery.ServiceInstance, 0, len(hosts))
	for _, host := range hosts {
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

// buildInstanceForm builds the URL-encoded form body for register/heartbeat requests.
func (p *Provider) buildInstanceForm(instance *discovery.ServiceInstance) url.Values {
	form := url.Values{}
	form.Set("ip", instance.IP)
	form.Set("port", fmt.Sprintf("%d", instance.Port))
	form.Set("serviceName", instance.Name)
	form.Set("namespaceId", p.cfg.Namespace)
	form.Set("groupName", p.cfg.Group)
	form.Set("healthy", "true")
	form.Set("enabled", "true")
	if instance.Metadata != nil {
		metaBytes, _ := json.Marshal(instance.Metadata)
		form.Set("metadata", string(metaBytes))
	}
	return form
}

// apiResponse is the common Nacos 3.x API response envelope.
type apiResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    string `json:"data"`
}

// checkAPIResponse reads the response body and checks for Nacos API-level errors.
func (p *Provider) checkAPIResponse(resp *http.Response, action string) error {
	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}

	if resp.StatusCode == http.StatusOK {
		var apiResp apiResponse
		if err := json.Unmarshal(bodyBytes, &apiResp); err != nil {
			// If we can't parse as JSON envelope but status is 200, accept it
			return nil
		}
		if apiResp.Code != 0 {
			return fmt.Errorf("%s returned code=%d: %s", action, apiResp.Code, apiResp.Message)
		}
		return nil
	}

	return fmt.Errorf("%s returned HTTP %d: %s", action, resp.StatusCode, string(bodyBytes))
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
