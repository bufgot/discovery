package eureka

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/bufgot/discovery"
)

// doReq issues an HTTP request and returns the response for status inspection.
func doReq(t *testing.T, client *http.Client, method, url string, body []byte) *http.Response {
	t.Helper()
	var rdr *bytes.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	} else {
		rdr = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatalf("build %s %s request: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, url, err)
	}
	return resp
}

// TestEurekaIntegration_RealServer runs the full register -> heartbeat ->
// deregister lifecycle against a real Eureka server (http://localhost:8761)
// and asserts the actual HTTP status codes at each step.
func TestEurekaIntegration_RealServer(t *testing.T) {
	if !checkEureka() {
		t.Skip("Eureka server not available at " + eurekaURL)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	app := "eureka-intg-svc"
	id := fmt.Sprintf("intg-%d", time.Now().UnixNano())
	inst := &discovery.ServiceInstance{
		ID:     id,
		Name:   app,
		IP:     "127.0.0.1",
		Port:   28880,
		Status: discovery.StatusUp,
	}

	p := New(Config{
		ServerURL:           eurekaURL,
		AppName:             app,
		HeartbeatInterval:   2 * time.Second,
		CacheRefreshInterval: 2 * time.Second,
	})
	defer p.Close()

	// ---------------------------------------------------------------
	// 1) REGISTER — raw POST with the exact body the provider sends.
	//    Real Eureka accepts 204 (No Content) on success.
	// ---------------------------------------------------------------
	body, err := json.Marshal(p.buildRegistrationJSON(inst))
	if err != nil {
		t.Fatalf("marshal registration: %v", err)
	}
	t.Logf("registration body: %s", body)
	regResp := doReq(t, client, http.MethodPost, fmt.Sprintf("%s/apps/%s", eurekaURL, app), body)
	regResp.Body.Close()
	t.Logf("REGISTER  -> HTTP %d", regResp.StatusCode)
	if regResp.StatusCode != http.StatusNoContent && regResp.StatusCode != http.StatusOK {
		t.Fatalf("register rejected: HTTP %d (expected 204/200)", regResp.StatusCode)
	}

	// Provider-level Register must also succeed (same instance, overwrite).
	if err := p.Register(inst); err != nil {
		t.Fatalf("provider Register: %v", err)
	}

	// Wait until the instance is visible on the server. A real Eureka server
	// serves reads from a read-only cache refreshed every ~30s, so this can
	// take up to ~35s for a freshly registered instance.
	visible := func() bool {
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			instances, err := p.Discover(app)
			if err != nil {
				t.Logf("discover err: %v", err)
			}
			ids := make([]string, 0, len(instances))
			for _, in := range instances {
				ids = append(ids, in.ID)
			}
			t.Logf("discover poll: len=%d ids=%v want=%s", len(ids), ids, id)
			for _, in := range instances {
				if in.ID == id {
					return true
				}
			}
			time.Sleep(2 * time.Second)
		}
		return false
	}
	if !visible() {
		t.Fatal("instance not visible on Eureka server after register")
	}
	t.Log("REGISTER  -> instance visible on server")

	// ---------------------------------------------------------------
	// 2) HEARTBEAT (renew) — PUT /apps/{app}/{id}?status=UP must be 200.
	// ---------------------------------------------------------------
	hbURL := fmt.Sprintf("%s/apps/%s/%s?status=UP", eurekaURL, app, id)
	hbResp := doReq(t, client, http.MethodPut, hbURL, nil)
	hbResp.Body.Close()
	t.Logf("HEARTBEAT -> HTTP %d", hbResp.StatusCode)
	if hbResp.StatusCode != http.StatusOK {
		t.Fatalf("heartbeat rejected: HTTP %d (expected 200)", hbResp.StatusCode)
	}

	// The provider's own heartbeat loop (2s interval) has been running since
	// Register; if the lease were wrong the instance would already be evicted.
	// Re-check visibility to confirm the lease survives the provider heartbeats.
	if !visible() {
		t.Fatal("instance disappeared during heartbeat window")
	}
	t.Log("HEARTBEAT -> lease still alive after provider heartbeat loop")

	// ---------------------------------------------------------------
	// 3) DEREGISTER — DELETE /apps/{app}/{id} must be 200, instance gone.
	// ---------------------------------------------------------------
	if err := p.Deregister(inst); err != nil {
		t.Fatalf("provider Deregister: %v", err)
	}

	gone := func() bool {
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			instances, err := p.Discover(app)
			if err != nil {
				t.Logf("discover err after deregister: %v", err)
				return false
			}
			found := false
			for _, in := range instances {
				if in.ID == id {
					found = true
					break
				}
			}
			if !found {
				return true
			}
			time.Sleep(2 * time.Second)
		}
		return false
	}
	if !gone() {
		t.Fatal("instance still present after deregister")
	}
	t.Log("DEREGISTER -> instance removed from server")
}
