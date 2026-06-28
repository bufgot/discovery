// Package etcd provides a Discovery implementation for Etcd.
//
// Usage:
//
//	p := etcd.New(etcd.Config{
//	    Endpoints: []string{"localhost:2379"},
//	    Prefix:    "/services/",
//	})
//	app := discovery.New(p)
package etcd

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/bufgot/discovery"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// Config holds Etcd-specific configuration.
type Config struct {
	// Endpoints is the list of Etcd server addresses.
	Endpoints []string

	// Prefix is the key prefix for service registration (e.g. "/services/").
	Prefix string

	// DialTimeout is the connection timeout. Default 5s.
	DialTimeout time.Duration

	// TTL is the default lease TTL for registrations. Default 10s.
	TTL int64
}

// Provider implements discovery.Discovery for Etcd.
type Provider struct {
	cfg    Config
	client *clientv3.Client

	mu     sync.RWMutex
	cache  map[string][]*discovery.ServiceInstance
	leases map[string]clientv3.LeaseID // key: instance key, value: lease ID

	watchers   map[string][]chan []*discovery.ServiceInstance
	watchersMu sync.Mutex

	ctx    context.Context
	cancel context.CancelFunc
}

// New creates a new Etcd Provider.
func New(cfg Config) (*Provider, error) {
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if cfg.TTL <= 0 {
		cfg.TTL = 10
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "/services/"
	}
	cfg.Prefix = strings.TrimRight(cfg.Prefix, "/") + "/"

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   cfg.Endpoints,
		DialTimeout: cfg.DialTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("etcd: connect: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	p := &Provider{
		cfg:      cfg,
		client:   cli,
		cache:    make(map[string][]*discovery.ServiceInstance),
		leases:   make(map[string]clientv3.LeaseID),
		watchers: make(map[string][]chan []*discovery.ServiceInstance),
		ctx:      ctx,
		cancel:   cancel,
	}

	log.Printf("[etcd] provider created: endpoints=%v prefix=%s", cfg.Endpoints, cfg.Prefix)

	return p, nil
}

// Name returns the provider name.
func (p *Provider) Name() string { return "etcd" }

// Register registers a service instance with Etcd using a lease for automatic expiration.
func (p *Provider) Register(instance *discovery.ServiceInstance) error {
	if instance.Status == "" {
		instance.Status = discovery.StatusUp
	}

	key := p.serviceKey(instance.Name, instanceKey(instance))
	value, err := json.Marshal(instance)
	if err != nil {
		return fmt.Errorf("etcd: marshal instance: %w", err)
	}

	// Create a lease for this instance
	ttl := p.cfg.TTL
	if instance.TTL > 0 {
		ttl = int64(instance.TTL.Seconds())
	}

	leaseResp, err := p.client.Grant(p.ctx, ttl)
	if err != nil {
		return fmt.Errorf("etcd: grant lease: %w", err)
	}

	_, err = p.client.Put(p.ctx, key, string(value), clientv3.WithLease(leaseResp.ID))
	if err != nil {
		// Try to revoke the lease on failure
		p.client.Revoke(p.ctx, leaseResp.ID)
		return fmt.Errorf("etcd: put %s: %w", key, err)
	}

	p.mu.Lock()
	p.leases[instanceKey(instance)] = leaseResp.ID
	p.mu.Unlock()

	// Start keep-alive goroutine
	go p.keepAliveLoop(instanceKey(instance), leaseResp.ID)

	log.Printf("[etcd] registered %s/%s (lease=%d, ttl=%ds)", instance.Name, instance.ID, leaseResp.ID, ttl)
	return nil
}

// Deregister removes a service instance from Etcd.
func (p *Provider) Deregister(instance *discovery.ServiceInstance) error {
	ikey := instanceKey(instance)

	p.mu.Lock()
	leaseID, hasLease := p.leases[ikey]
	delete(p.leases, ikey)
	p.mu.Unlock()

	key := p.serviceKey(instance.Name, ikey)

	_, err := p.client.Delete(p.ctx, key)
	if err != nil {
		return fmt.Errorf("etcd: delete %s: %w", key, err)
	}

	if hasLease {
		p.client.Revoke(p.ctx, leaseID)
	}

	log.Printf("[etcd] deregistered %s/%s", instance.Name, instance.ID)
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

// Watch starts monitoring instance changes for the given service name using Etcd's native Watch API.
func (p *Provider) Watch(serviceName string) (<-chan []*discovery.ServiceInstance, error) {
	ch := make(chan []*discovery.ServiceInstance, 1)
	prefix := p.servicePrefix(serviceName)

	// Start Etcd watch
	watchCh := p.client.Watch(p.ctx, prefix, clientv3.WithPrefix())

	go func() {
		defer close(ch)

		// Send initial snapshot
		instances, err := p.fetchInstances(serviceName)
		if err == nil {
			select {
			case ch <- instances:
			case <-p.ctx.Done():
				return
			}
		}

		for watchResp := range watchCh {
			if watchResp.Canceled {
				return
			}

			// Re-fetch on any change and push to channel
			instances, err := p.fetchInstances(serviceName)
			if err != nil {
				log.Printf("[etcd] watch fetch %s: %v", serviceName, err)
				continue
			}

			p.mu.Lock()
			p.cache[serviceName] = instances
			p.mu.Unlock()

			select {
			case ch <- instances:
			case <-p.ctx.Done():
				return
			}
		}
	}()

	return ch, nil
}

// Close shuts down the Etcd client and releases resources.
func (p *Provider) Close() {
	p.cancel()
	p.client.Close()
	log.Println("[etcd] provider closed")
}

// keepAliveLoop continuously renews the lease to keep the registration alive.
func (p *Provider) keepAliveLoop(ikey string, leaseID clientv3.LeaseID) {
	ch, err := p.client.KeepAlive(p.ctx, leaseID)
	if err != nil {
		log.Printf("[etcd] keepalive %s failed: %v", ikey, err)
		return
	}

	for range ch {
		// Lease renewed; check if still registered
		p.mu.RLock()
		_, exists := p.leases[ikey]
		p.mu.RUnlock()
		if !exists {
			return
		}
	}
}

// fetchInstances queries Etcd for the current instance list of a service.
func (p *Provider) fetchInstances(serviceName string) ([]*discovery.ServiceInstance, error) {
	prefix := p.servicePrefix(serviceName)

	resp, err := p.client.Get(p.ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("etcd: get prefix %s: %w", prefix, err)
	}

	instances := make([]*discovery.ServiceInstance, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var inst discovery.ServiceInstance
		if err := json.Unmarshal(kv.Value, &inst); err != nil {
			log.Printf("[etcd] unmarshal instance %s: %v", string(kv.Key), err)
			continue
		}
		if inst.Status != discovery.StatusUp {
			continue
		}
		instances = append(instances, &inst)
	}

	return instances, nil
}

// servicePrefix returns the Etcd key prefix for a given service name.
func (p *Provider) servicePrefix(serviceName string) string {
	return p.cfg.Prefix + serviceName + "/"
}

// serviceKey returns the full Etcd key for an instance.
func (p *Provider) serviceKey(serviceName, instanceID string) string {
	return p.servicePrefix(serviceName) + instanceID
}

// instanceKey returns a unique key for an instance.
func instanceKey(instance *discovery.ServiceInstance) string {
	if instance.ID != "" {
		return instance.ID
	}
	return fmt.Sprintf("%s:%d", instance.IP, instance.Port)
}

// Ensure interface implementation
var _ discovery.Discovery = (*Provider)(nil)
