package tests

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"intercom-gateway/src/gateway"
)

// The Supervisor picks the ingress port (ingress_port: 0, issue #1); the
// gateway asks it for that port and its slug with its token.
func TestAppInfoFromSupervisor(t *testing.T) {
	sup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/addons/self/info" || r.Header.Get("Authorization") != "Bearer tok" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"result":"ok","data":{"slug":"9eecc701_intercom_gateway","ingress_port":62123,"ingress":true}}`))
	}))
	t.Cleanup(sup.Close)

	slug, port, err := gateway.AppInfo(sup.URL, "tok")
	if err != nil || slug != "9eecc701_intercom_gateway" || port != 62123 {
		t.Fatalf("got %q %d %v", slug, port, err)
	}
	if _, _, err := gateway.AppInfo(sup.URL, "wrong"); err == nil {
		t.Fatal("a refused request gave no error")
	}
}

// Without a port in the Supervisor's answer the page would listen where
// ingress does not look, so that is an error.
func TestAppInfoWithoutPort(t *testing.T) {
	sup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"result":"ok","data":{"slug":"9eecc701_intercom_gateway","ingress_port":0}}`))
	}))
	t.Cleanup(sup.Close)
	if _, _, err := gateway.AppInfo(sup.URL, "tok"); err == nil {
		t.Fatal("no error for a missing ingress port")
	}
}

// Without its slug Intercom Satellite cannot reach the relay, so that is an
// error too.
func TestAppInfoWithoutSlug(t *testing.T) {
	sup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"result":"ok","data":{"ingress_port":62123}}`))
	}))
	t.Cleanup(sup.Close)
	if _, _, err := gateway.AppInfo(sup.URL, "tok"); err == nil {
		t.Fatal("no error for a missing slug")
	}
}
