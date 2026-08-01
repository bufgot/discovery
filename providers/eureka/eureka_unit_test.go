package eureka

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/bufgot/discovery"
)

func TestName(t *testing.T) {
	p := &Provider{}
	if p.Name() != "eureka" {
		t.Fatalf("expected 'eureka', got %q", p.Name())
	}
}

func TestInstanceKey(t *testing.T) {
	tests := []struct {
		name string
		inst *discovery.ServiceInstance
		want string
	}{
		{"with ID", &discovery.ServiceInstance{ID: "abc-123"}, "abc-123"},
		{"without ID", &discovery.ServiceInstance{IP: "10.0.0.1", Port: 8080}, "10.0.0.1:8080"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := instanceKey(tt.inst)
			if got != tt.want {
				t.Fatalf("instanceKey() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestInstancesEqual(t *testing.T) {
	inst := func(id, ip string, port int, status string) *discovery.ServiceInstance {
		return &discovery.ServiceInstance{ID: id, IP: ip, Port: port, Status: status}
	}

	tests := []struct {
		name string
		a    []*discovery.ServiceInstance
		b    []*discovery.ServiceInstance
		want bool
	}{
		{
			name: "equal",
			a:    []*discovery.ServiceInstance{inst("a", "1.1.1.1", 80, discovery.StatusUp)},
			b:    []*discovery.ServiceInstance{inst("a", "1.1.1.1", 80, discovery.StatusUp)},
			want: true,
		},
		{
			name: "different length",
			a:    []*discovery.ServiceInstance{inst("a", "1.1.1.1", 80, discovery.StatusUp)},
			b:    []*discovery.ServiceInstance{},
			want: false,
		},
		{
			name: "different ID",
			a:    []*discovery.ServiceInstance{inst("a", "1.1.1.1", 80, discovery.StatusUp)},
			b:    []*discovery.ServiceInstance{inst("b", "1.1.1.1", 80, discovery.StatusUp)},
			want: false,
		},
		{
			name: "different IP",
			a:    []*discovery.ServiceInstance{inst("a", "1.1.1.1", 80, discovery.StatusUp)},
			b:    []*discovery.ServiceInstance{inst("a", "2.2.2.2", 80, discovery.StatusUp)},
			want: false,
		},
		{
			name: "different Port",
			a:    []*discovery.ServiceInstance{inst("a", "1.1.1.1", 80, discovery.StatusUp)},
			b:    []*discovery.ServiceInstance{inst("a", "1.1.1.1", 8080, discovery.StatusUp)},
			want: false,
		},
		{
			name: "different Status",
			a:    []*discovery.ServiceInstance{inst("a", "1.1.1.1", 80, discovery.StatusUp)},
			b:    []*discovery.ServiceInstance{inst("a", "1.1.1.1", 80, discovery.StatusDown)},
			want: false,
		},
		{
			name: "both empty",
			a:    []*discovery.ServiceInstance{},
			b:    []*discovery.ServiceInstance{},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := instancesEqual(tt.a, tt.b)
			if got != tt.want {
				t.Fatalf("instancesEqual() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBuildRegistrationJSON(t *testing.T) {
	p := &Provider{cfg: Config{AppName: "test-app"}}
	inst := &discovery.ServiceInstance{
		ID:   "inst-1",
		Name: "test-app",
		IP:   "10.0.0.1",
		Port: 8080,
	}
	reg := p.buildRegistrationJSON(inst)
	if reg == nil {
		t.Fatal("buildRegistrationJSON returned nil")
	}
	// buildRegistrationJSON returns an anonymous struct via interface{}
	// Verify the map representation can be marshalled
	jsonBytes, err := json.Marshal(reg)
	if err != nil {
		t.Fatalf("marshal registration: %v", err)
	}
	if !bytes.Contains(jsonBytes, []byte("inst-1")) {
		t.Fatalf("expected inst-1 in JSON: %s", string(jsonBytes))
	}
}

func TestProvider_ImplementsDiscovery(t *testing.T) {
	var _ discovery.Discovery = (*Provider)(nil)
}
