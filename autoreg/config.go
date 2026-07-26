package autoreg

import (
	"fmt"
	"time"

	"github.com/bufgot/discovery"
	"github.com/spf13/viper"
)

// RegistryEntry holds the configuration for a single service registry.
// It supports etcd, nacos, and eureka. The Type field is inferred from the
// config key name ("etcd"/"nacos"/"eureka") if not explicitly set.
type RegistryEntry struct {
	Type              string        `mapstructure:"type"`
	Endpoints         []string      `mapstructure:"endpoints"`
	ServerURL         string        `mapstructure:"server_url"`
	ServerAddr        string        `mapstructure:"server_addr"`
	Namespace         string        `mapstructure:"namespace"`
	Group             string        `mapstructure:"group"`
	Prefix            string        `mapstructure:"prefix"`
	HeartbeatInterval time.Duration `mapstructure:"heartbeat_interval"`
}

// IsEnabled returns true if the registry has enough configuration to connect.
func (re *RegistryEntry) IsEnabled() bool {
	switch re.Type {
	case "etcd":
		return len(re.Endpoints) > 0
	case "nacos":
		return re.ServerAddr != "" || len(re.Endpoints) > 0
	case "eureka":
		return re.ServerURL != "" || len(re.Endpoints) > 0
	}
	return false
}

// InstanceConfig holds the local service instance identity, parsed from config.
type InstanceConfig struct {
	ServiceName       string            `mapstructure:"service_name"`
	IP                string            `mapstructure:"ip"`
	Port              int               `mapstructure:"port"`
	InstanceID        string            `mapstructure:"instance_id"`
	Metadata          map[string]string `mapstructure:"metadata"`
	HeartbeatInterval time.Duration     `mapstructure:"heartbeat_interval"`
}

func (ic *InstanceConfig) toDiscovery() *discovery.ServiceInstance {
	inst := &discovery.ServiceInstance{
		ID:       ic.InstanceID,
		Name:     ic.ServiceName,
		IP:       ic.IP,
		Port:     ic.Port,
		Metadata: ic.Metadata,
		Status:   discovery.StatusUp,
	}
	if ic.HeartbeatInterval > 0 {
		inst.TTL = ic.HeartbeatInterval * 2
	}
	if inst.ID == "" {
		inst.ID = fmt.Sprintf("%s:%d", inst.IP, inst.Port)
	}
	return inst
}

// BootstrapConfig is the top-level discovery bootstrap configuration.
type BootstrapConfig struct {
	Instance     *InstanceConfig            `mapstructure:"instance"`
	Registries   map[string]*RegistryEntry  `mapstructure:"registries"`
	Dependencies []string                   `mapstructure:"dependencies"`
}

// parseBootstrapConfig reads the BootstrapConfig from a viper sub-tree.
func parseBootstrapConfig(v *viper.Viper, cfgKey string) *BootstrapConfig {
	sub := v.Sub(cfgKey)
	if sub == nil {
		return nil
	}
	cfg := &BootstrapConfig{}
	if err := sub.Unmarshal(cfg); err != nil {
		return nil
	}
	// Infer type from key name if not set
	for name, reg := range cfg.Registries {
		if reg.Type == "" {
			reg.Type = name
		}
	}
	return cfg
}
