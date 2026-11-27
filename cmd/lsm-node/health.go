package main

import (
	"fmt"
	"net/http"
)

// healthHandler serves the probes of process supervisors such as
// Kubernetes:
//
//	GET /livez   200 while the process runs
//	GET /readyz  200 if the node can serve clients, else 503 with the reason
func healthHandler(ready func() (bool, string)) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		ok, reason := ready()
		if !ok {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		fmt.Fprintln(w, reason)
	})
	return mux
}
