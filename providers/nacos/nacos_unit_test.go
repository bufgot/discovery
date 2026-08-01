package nacos

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/bufgot/discovery"
)

func TestName(t *testing.T) {
	p := &Provider{}
	if p.Name() != "nacos" {
		t.Fatalf("expected 'nacos', got %q", p.Name())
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
		{"empty ID, use IP:Port", &discovery.ServiceInstance{IP: "192.168.1.1", Port: 9090}, "192.168.1.1:9090"},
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
		{
			name: "multiple equal",
			a:    []*discovery.ServiceInstance{
				inst("a", "1.1.1.1", 80, discovery.StatusUp),
				inst("b", "2.2.2.2", 443, discovery.StatusUp),
			},
			b: []*discovery.ServiceInstance{
				inst("a", "1.1.1.1", 80, discovery.StatusUp),
				inst("b", "2.2.2.2", 443, discovery.StatusUp),
			},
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

func TestCheckAPIResponse(t *testing.T) {
	p := &Provider{}

	tests := []struct {
		name       string
		statusCode int
		body       string
		wantErr    bool
	}{
		{
			name:       "success",
			statusCode: http.StatusOK,
			body:       `{"code":0,"message":"ok"}`,
			wantErr:    false,
		},
		{
			name:       "success non-JSON",
			statusCode: http.StatusOK,
			body:       "ok",
			wantErr:    false,
		},
		{
			name:       "error code",
			statusCode: http.StatusOK,
			body:       `{"code":500,"message":"internal error"}`,
			wantErr:    true,
		},
		{
			name:       "HTTP error",
			statusCode: http.StatusInternalServerError,
			body:       "server error",
			wantErr:    true,
		},
		{
			name:       "HTTP not found",
			statusCode: http.StatusNotFound,
			body:       "not found",
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := &http.Response{
				StatusCode: tt.statusCode,
				Body:       io.NopCloser(bytes.NewBufferString(tt.body)),
			}
			err := p.checkAPIResponse(resp, "test-action")
			if tt.wantErr && err == nil {
				t.Fatal("expected error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestProvider_ImplementsDiscovery(t *testing.T) {
	var _ discovery.Discovery = (*Provider)(nil)
}

func TestNew_Defaults(t *testing.T) {
	// Test that New sets defaults when config fields are empty/zero.
	p := New(Config{})
	if p.cfg.Namespace != "public" {
		t.Fatalf("expected Namespace 'public', got %q", p.cfg.Namespace)
	}
	if p.cfg.Group != "DEFAULT_GROUP" {
		t.Fatalf("expected Group 'DEFAULT_GROUP', got %q", p.cfg.Group)
	}
	if p.cfg.HeartbeatInterval != 5*time.Second {
		t.Fatalf("expected HeartbeatInterval 5s, got %v", p.cfg.HeartbeatInterval)
	}
	if p.cfg.CacheRefreshInterval != 10*time.Second {
		t.Fatalf("expected CacheRefreshInterval 10s, got %v", p.cfg.CacheRefreshInterval)
	}
	p.Close()
}

func TestNew_WithCredentials(t *testing.T) {
	// Test New with credentials but no server: login should fail gracefully
	// and the Provider should still be created (login error is non-fatal).
	p := New(Config{
		Username: "testuser",
		Password: "testpass",
	})
	// AccessToken should remain empty since login fails (no server)
	if p.accessToken != "" {
		t.Fatalf("expected empty accessToken when login fails, got %q", p.accessToken)
	}
	p.Close()
}

func TestBuildInstanceForm_NoMetadata(t *testing.T) {
	p := &Provider{cfg: Config{
		Namespace: "public",
		Group:     "DEFAULT_GROUP",
	}}
	inst := &discovery.ServiceInstance{
		IP:   "10.0.0.1",
		Port: 8080,
		Name: "test-svc",
	}
	form := p.buildInstanceForm(inst)
	if form.Get("ip") != "10.0.0.1" {
		t.Fatalf("expected ip '10.0.0.1', got %q", form.Get("ip"))
	}
	if form.Get("port") != "8080" {
		t.Fatalf("expected port '8080', got %q", form.Get("port"))
	}
	if form.Get("serviceName") != "test-svc" {
		t.Fatalf("expected serviceName 'test-svc', got %q", form.Get("serviceName"))
	}
	if form.Get("namespaceId") != "public" {
		t.Fatalf("expected namespaceId 'public', got %q", form.Get("namespaceId"))
	}
	if form.Get("groupName") != "DEFAULT_GROUP" {
		t.Fatalf("expected groupName 'DEFAULT_GROUP', got %q", form.Get("groupName"))
	}
	if form.Get("healthy") != "true" {
		t.Fatalf("expected healthy 'true', got %q", form.Get("healthy"))
	}
	if form.Get("enabled") != "true" {
		t.Fatalf("expected enabled 'true', got %q", form.Get("enabled"))
	}
	// No metadata set → metadata field should be empty
	if form.Get("metadata") != "" {
		t.Fatalf("expected empty metadata, got %q", form.Get("metadata"))
	}
}

func TestBuildInstanceForm_WithMetadata(t *testing.T) {
	p := &Provider{cfg: Config{
		Namespace: "custom-ns",
		Group:     "custom-group",
	}}
	inst := &discovery.ServiceInstance{
		IP:       "192.168.1.1",
		Port:     9090,
		Name:     "meta-svc",
		Metadata: map[string]string{"version": "1.0", "env": "prod"},
	}
	form := p.buildInstanceForm(inst)
	if form.Get("namespaceId") != "custom-ns" {
		t.Fatalf("expected namespaceId 'custom-ns', got %q", form.Get("namespaceId"))
	}
	if form.Get("groupName") != "custom-group" {
		t.Fatalf("expected groupName 'custom-group', got %q", form.Get("groupName"))
	}
	// Metadata should be JSON-encoded
	if form.Get("metadata") == "" {
		t.Fatal("expected non-empty metadata")
	}
	// Verify JSON round-trip
	var meta map[string]string
	if err := json.Unmarshal([]byte(form.Get("metadata")), &meta); err != nil {
		t.Fatalf("metadata JSON parse: %v", err)
	}
	if meta["version"] != "1.0" || meta["env"] != "prod" {
		t.Fatalf("unexpected metadata content: %v", meta)
	}
}

func TestCheckAPIResponse_ReadAllError(t *testing.T) {
	// Covers the io.ReadAll error path.
	p := &Provider{}
	errReader := &errorReader{}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(errReader),
	}
	err := p.checkAPIResponse(resp, "read-test")
	if err == nil {
		t.Fatal("expected error from failing reader")
	}
}

// errorReader always returns an error on Read.
type errorReader struct{}

func (e *errorReader) Read([]byte) (int, error) {
	return 0, fmt.Errorf("simulated read error")
}

func TestBuildInstanceForm_AllFields(t *testing.T) {
	p := &Provider{cfg: Config{
		Namespace: "ns1",
		Group:     "g1",
	}}
	inst := &discovery.ServiceInstance{
		IP:       "172.16.0.1",
		Port:     3000,
		Name:     "full-svc",
		Metadata: map[string]string{"k": "v"},
	}
	form := p.buildInstanceForm(inst)
	// Verify all expected keys exist
	expectedKeys := []string{"ip", "port", "serviceName", "namespaceId", "groupName", "healthy", "enabled", "metadata"}
	for _, k := range expectedKeys {
		if form.Get(k) == "" && k != "metadata" {
			t.Fatalf("expected key %q to have a value", k)
		}
	}
	if form.Get("ip") != "172.16.0.1" {
		t.Fatalf("expected ip '172.16.0.1', got %q", form.Get("ip"))
	}
	if form.Get("port") != "3000" {
		t.Fatalf("expected port '3000', got %q", form.Get("port"))
	}
}
