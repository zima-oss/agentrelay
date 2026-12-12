package awslambda

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"testing"

	"github.com/aws/aws-lambda-go/events"

	"github.com/zima-oss/agentrelay/internal/task"
)

func urlEvent(method, path, body string) events.LambdaFunctionURLRequest {
	event := events.LambdaFunctionURLRequest{
		RawPath: path, RawQueryString: "wait=1", Body: body,
		Headers: map[string]string{"content-type": "application/json", "authorization": "Bearer t"},
		Cookies: []string{"a=1", "b=2"},
	}
	event.RequestContext.DomainName = "abc.lambda-url.us-east-1.on.aws"
	event.RequestContext.HTTP.Method = method
	event.RequestContext.HTTP.SourceIP = "203.0.113.7"
	return event
}

// The handler sees the request as a server would, and its answer goes back
// with status, headers, cookies and body.
func TestHTTPRoundTrip(t *testing.T) {
	flushed := 0
	handler := HTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch {
		case r.Method != http.MethodPost, r.URL.Path != "/mcp", r.URL.Query().Get("wait") != "1",
			r.Host != "abc.lambda-url.us-east-1.on.aws", r.Header.Get("Authorization") != "Bearer t",
			r.Header.Get("Cookie") != "a=1; b=2", string(body) != `{"x":1}`, r.ContentLength != 7:
			t.Errorf("request %s %s host %s headers %v body %q", r.Method, r.URL, r.Host, r.Header, body)
		}
		http.SetCookie(w, &http.Cookie{Name: "c", Value: "3"})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}), func(context.Context) { flushed++ })

	resp, err := handler(context.Background(), urlEvent(http.MethodPost, "/mcp", `{"x":1}`))
	if err != nil || resp.StatusCode != http.StatusAccepted || resp.Body != `{"ok":true}` || resp.IsBase64Encoded ||
		resp.Headers["Content-Type"] != "application/json" || len(resp.Cookies) != 1 || flushed != 1 {
		t.Fatalf("resp %+v, err %v, flushed %d", resp, err, flushed)
	}
}

// Binary bodies travel base64-encoded both ways.
func TestHTTPBinary(t *testing.T) {
	raw := []byte{0xff, 0x00, 0xfe}
	handler := HTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_, _ = w.Write(body)
	}), func(context.Context) {})
	event := urlEvent(http.MethodPost, "/", base64.StdEncoding.EncodeToString(raw))
	event.IsBase64Encoded = true
	resp, _ := handler(context.Background(), event)
	if !resp.IsBase64Encoded || resp.Body != base64.StdEncoding.EncodeToString(raw) {
		t.Fatalf("resp %+v", resp)
	}
	event.Body = "not base64!"
	if resp, _ := handler(context.Background(), event); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad base64: status %d", resp.StatusCode)
	}
}

type runner map[string]error

func (r runner) Run(_ context.Context, id string) (*task.Task, error) {
	if err := r[id]; err != nil {
		return nil, err
	}
	return &task.Task{ID: id, Status: task.StatusCompleted}, nil
}

// Only the records whose run failed go back to SQS.
func TestSQSReportsFailures(t *testing.T) {
	flushed := 0
	handler := SQS(runner{"bad": errors.New("store down")}, slog.New(slog.DiscardHandler), func(context.Context) { flushed++ })
	resp, err := handler(context.Background(), events.SQSEvent{Records: []events.SQSMessage{
		{MessageId: "m1", Body: "good"}, {MessageId: "m2", Body: "bad"}, {MessageId: "m3", Body: "good"},
	}})
	if err != nil || len(resp.BatchItemFailures) != 1 || resp.BatchItemFailures[0].ItemIdentifier != "m2" || flushed != 1 {
		t.Fatalf("resp %+v, err %v, flushed %d", resp, err, flushed)
	}
}
