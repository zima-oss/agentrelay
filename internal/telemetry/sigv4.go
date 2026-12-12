package telemetry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// SigV4 is an http.RoundTripper that signs every request with AWS
// Signature Version 4, as X-Ray's OTLP endpoint
// (https://xray.<region>.amazonaws.com/v1/traces, service "xray") requires.
// The credentials come from the provider each time (on Lambda: the
// function's role, refreshed by the SDK), never from our configuration.
type SigV4 struct {
	Credentials aws.CredentialsProvider
	Region      string
	Service     string
	Next        http.RoundTripper // nil: http.DefaultTransport
	Now         func() time.Time  // nil: time.Now
}

// RoundTrip signs a copy of req and sends it.
func (s SigV4) RoundTrip(req *http.Request) (*http.Response, error) {
	// The signature covers the body's hash, so read it whole; OTLP
	// requests are small batches.
	var body []byte
	if req.Body != nil {
		read, err := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("sigv4: read body: %w", err)
		}
		body = read
	}
	creds, err := s.Credentials.Retrieve(req.Context())
	if err != nil {
		return nil, fmt.Errorf("sigv4: credentials: %w", err)
	}
	signed := req.Clone(req.Context())
	signed.Body = io.NopCloser(bytes.NewReader(body))
	signed.ContentLength = int64(len(body))
	sum := sha256.Sum256(body)
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	if err := v4.NewSigner().SignHTTP(context.WithoutCancel(req.Context()), creds, signed, hex.EncodeToString(sum[:]), s.Service, s.Region, now()); err != nil {
		return nil, fmt.Errorf("sigv4: sign: %w", err)
	}
	next := s.Next
	if next == nil {
		next = http.DefaultTransport
	}
	resp, err := next.RoundTrip(signed)
	if err != nil {
		return nil, fmt.Errorf("sigv4: %w", err)
	}
	return resp, nil
}
