package httpserver

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGuard(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		host       string
		header     map[string]string
		wantStatus int
	}{
		{name: "localhost", method: http.MethodGet, host: "localhost:8080", wantStatus: http.StatusOK},
		{name: "listed name, any case, trailing dot", method: http.MethodGet, host: "API.Example.com.", wantStatus: http.StatusOK},
		{name: "IPv4 address", method: http.MethodGet, host: "127.0.0.1:8080", wantStatus: http.StatusOK},
		{name: "IPv6 address", method: http.MethodGet, host: "[::1]:8080", wantStatus: http.StatusOK},
		{name: "unknown name", method: http.MethodGet, host: "rebound.example.net:8080", wantStatus: http.StatusMisdirectedRequest},
		{name: "name under a wildcard", method: http.MethodGet, host: "abc.lambda-url.us-east-1.on.aws", wantStatus: http.StatusOK},
		{name: "the wildcard's own domain", method: http.MethodGet, host: "lambda-url.us-east-1.on.aws", wantStatus: http.StatusMisdirectedRequest},
		{name: "a look-alike suffix", method: http.MethodGet, host: "evil-lambda-url.us-east-1.on.aws", wantStatus: http.StatusMisdirectedRequest},
		{name: "no host", method: http.MethodGet, host: "", wantStatus: http.StatusMisdirectedRequest},
		{name: "same-origin POST", method: http.MethodPost, host: "localhost:8080",
			header: map[string]string{"Sec-Fetch-Site": "same-origin"}, wantStatus: http.StatusOK},
		{name: "POST without browser headers", method: http.MethodPost, host: "localhost:8080", wantStatus: http.StatusOK},
		{name: "cross-site POST", method: http.MethodPost, host: "localhost:8080",
			header: map[string]string{"Sec-Fetch-Site": "cross-site"}, wantStatus: http.StatusForbidden},
		{name: "POST from another origin", method: http.MethodPost, host: "localhost:8080",
			header: map[string]string{"Origin": "https://attacker.example"}, wantStatus: http.StatusForbidden},
		{name: "cross-site GET", method: http.MethodGet, host: "localhost:8080",
			header: map[string]string{"Sec-Fetch-Site": "cross-site"}, wantStatus: http.StatusOK},
	}
	handler := Guard([]string{"localhost", "api.example.com", "*.lambda-url.us-east-1.on.aws"}, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tt.method, "/", nil)
			req.Host = tt.host
			for key, value := range tt.header {
				req.Header.Set(key, value)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tt.wantStatus {
				t.Errorf("%s Host %q: status %d, want %d", tt.method, tt.host, rec.Code, tt.wantStatus)
			}
		})
	}
}

func TestBearer(t *testing.T) {
	handler := Bearer("s3cret", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	tests := []struct {
		name, method, path, auth string
		want                     int
	}{
		{"right token", http.MethodPost, "/mcp", "Bearer s3cret", http.StatusOK},
		{"no token", http.MethodPost, "/mcp", "", http.StatusUnauthorized},
		{"wrong token", http.MethodPost, "/mcp", "Bearer s3cre", http.StatusUnauthorized},
		{"token without the scheme", http.MethodPost, "/mcp", "s3cret", http.StatusUnauthorized},
		{"health check is open", http.MethodGet, "/healthz", "", http.StatusOK},
		{"anything else is not", http.MethodGet, "/v1/tasks/x", "", http.StatusUnauthorized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, nil)
			if tt.auth != "" {
				req.Header.Set("Authorization", tt.auth)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tt.want {
				t.Errorf("status %d, want %d", rec.Code, tt.want)
			}
			if rec.Code == http.StatusUnauthorized && rec.Header().Get("WWW-Authenticate") == "" {
				t.Error("401 without WWW-Authenticate")
			}
		})
	}
}
