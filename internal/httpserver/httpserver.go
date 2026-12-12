// Package httpserver holds what every HTTP route of agentrelay shares before any route runs.
// Today that is Guard; the health route and the middleware move here when a second interface
// (A2A) shares the mux.
package httpserver

import (
	"crypto/subtle"
	"encoding/json"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// Guard refuses what a web page can make a browser send, before any route runs:
//   - a Host that is not an IP address and not one of hosts gets 421 Misdirected Request, so a name
//     an attacker points at this address (DNS rebinding) reaches nothing. An entry "*.example.com"
//     allows every name under example.com (not example.com itself): a Lambda Function URL's name
//     is known only after the function exists, so its configuration names the domain;
//   - a cross-origin POST, PUT, PATCH or DELETE from a browser gets 403 (http.CrossOriginProtection).
//
// Clients that are not browsers (curl, MCP clients, SDKs) send neither Origin nor Sec-Fetch-Site
// and pass the second check.
func Guard(hosts []string, next http.Handler) http.Handler {
	allowed := make(map[string]bool, len(hosts))
	var suffixes []string
	for _, host := range hosts {
		if rest, ok := strings.CutPrefix(host, "*."); ok {
			suffixes = append(suffixes, "."+normalHost(rest))
			continue
		}
		allowed[normalHost(host)] = true
	}
	known := func(host string) bool {
		if allowed[host] {
			return true
		}
		for _, suffix := range suffixes {
			if strings.HasSuffix(host, suffix) {
				return true
			}
		}
		return false
	}
	protection := http.NewCrossOriginProtection()
	protection.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusForbidden, "cross-origin request refused")
	}))
	checked := protection.Handler(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if name, _, err := net.SplitHostPort(host); err == nil {
			host = name
		}
		host = normalHost(host)
		if _, err := netip.ParseAddr(host); err != nil && !known(host) {
			writeError(w, http.StatusMisdirectedRequest, "this server does not answer for that host")
			return
		}
		checked.ServeHTTP(w, r)
	})
}

// normalHost lower-cases a host name and drops IPv6 brackets and a trailing dot.
func normalHost(host string) string {
	return strings.TrimSuffix(strings.ToLower(strings.Trim(host, "[]")), ".")
}

// writeError writes the same error body as internal/httpapi: {"error": msg}.
func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// Bearer lets a request through only with "Authorization: Bearer <token>".
// It guards the public Function URL, which anyone can reach: without it,
// anyone could run code and spend the Claude API key. GET /healthz stays
// open. The comparison takes the same time whatever the token, so the
// answer time tells nothing about how much of a guess was right.
func Bearer(token string, next http.Handler) http.Handler {
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="agentrelay"`)
			writeError(w, http.StatusUnauthorized, "missing or wrong bearer token")
			return
		}
		next.ServeHTTP(w, r)
	})
}
