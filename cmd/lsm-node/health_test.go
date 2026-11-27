package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthEndpoints(t *testing.T) {
	ready, reason := false, "no meta group leader known"
	server := httptest.NewServer(healthHandler(func() (bool, string) { return ready, reason }))
	defer server.Close()
	get := func(path string) (int, string) {
		t.Helper()
		response, err := http.Get(server.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, strings.TrimSpace(string(body))
	}
	if code, _ := get("/livez"); code != 200 {
		t.Fatalf("/livez = %d", code)
	}
	if code, body := get("/readyz"); code != 503 || body != reason {
		t.Fatalf("/readyz while not ready = %d %q", code, body)
	}
	ready, reason = true, "ok"
	if code, body := get("/readyz"); code != 200 || body != "ok" {
		t.Fatalf("/readyz while ready = %d %q", code, body)
	}
}
