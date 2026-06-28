package discovery

import "time"

// ServiceInstance represents a registered microservice instance.
type ServiceInstance struct {
	// ID is the unique identifier of this instance within the registry.
	ID string `json:"id"`

	// Name is the logical service name (e.g. "order-service").
	Name string `json:"name"`

	// IP is the host address of this instance.
	IP string `json:"ip"`

	// Port is the listening port of this instance.
	Port int `json:"port"`

	// Metadata holds arbitrary key-value pairs (version, zone, region, etc.).
	Metadata map[string]string `json:"metadata,omitempty"`

	// Status indicates the health state: UP, DOWN, STARTING, OUT_OF_SERVICE.
	Status string `json:"status"`

	// TTL is the time-to-live for the registration lease. <=0 means no lease.
	TTL time.Duration `json:"-"`
}

// InstanceStatus constants.
const (
	StatusUp           = "UP"
	StatusDown         = "DOWN"
	StatusStarting     = "STARTING"
	StatusOutOfService = "OUT_OF_SERVICE"
)

// Registrar handles service instance registration and deregistration.
type Registrar interface {
	// Register registers a service instance with the registry.
	// Implementations should support heartbeat/lease renewal when TTL > 0.
	Register(instance *ServiceInstance) error

	// Deregister removes a service instance from the registry.
	Deregister(instance *ServiceInstance) error
}

// Discoverer retrieves service instance lists by service name.
type Discoverer interface {
	// Discover returns all healthy instances for the given service name.
	// Implementations should support local caching.
	Discover(serviceName string) ([]*ServiceInstance, error)
}

// Watcher monitors service instance changes in real time.
type Watcher interface {
	// Watch returns a channel that emits the latest instance list whenever
	// instances for the given service name change.
	// The returned channel is closed when the watcher is stopped.
	Watch(serviceName string) (<-chan []*ServiceInstance, error)
}

// Discovery is the composite facade interface for service discovery.
// Implementations must satisfy Registrar, Discoverer, and Watcher.
type Discovery interface {
	Registrar
	Discoverer
	Watcher

	// Name returns the provider name for logging and identification.
	Name() string
}
