// Package awslambda runs agentrelay's handlers on AWS Lambda.
//
// The same binary runs in three ways (AGENTRELAY_MODE): as a local server,
// as the HTTP Lambda behind a Function URL, and as the worker Lambda fed by
// SQS. This package holds the two Lambda shapes, as plain functions from an
// event to a response, so tests call them without the Lambda runtime:
//
//   - HTTP turns a Function URL event into an *http.Request, runs the
//     ordinary http.Handler (the same mux as locally: MCP and the HTTP API)
//     and turns the recorded answer back into the event's response.
//   - SQS runs each record's task id through a Runner and reports the ones
//     that failed, so SQS redelivers only those (ReportBatchItemFailures).
//
// After every invocation both call flush: Lambda freezes the process when
// the handler returns, so spans still queued would leave only on the next
// invocation, or never.
package awslambda

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"unicode/utf8"

	"github.com/aws/aws-lambda-go/events"

	"github.com/zima-oss/agentrelay/internal/task"
)

// Flush sends what the process still holds (spans) before Lambda freezes it.
type Flush func(ctx context.Context)

// HTTP returns a Function URL handler that serves requests with handler.
func HTTP(handler http.Handler, flush Flush) func(context.Context, events.LambdaFunctionURLRequest) (events.LambdaFunctionURLResponse, error) {
	return func(ctx context.Context, event events.LambdaFunctionURLRequest) (events.LambdaFunctionURLResponse, error) {
		defer flush(ctx)
		req, err := toRequest(ctx, event)
		if err != nil {
			return events.LambdaFunctionURLResponse{StatusCode: http.StatusBadRequest, Body: `{"error":"bad request"}`}, nil
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return toResponse(rec), nil
	}
}

func toRequest(ctx context.Context, event events.LambdaFunctionURLRequest) (*http.Request, error) {
	body := []byte(event.Body)
	if event.IsBase64Encoded {
		decoded, err := base64.StdEncoding.DecodeString(event.Body)
		if err != nil {
			return nil, fmt.Errorf("awslambda: body: %w", err)
		}
		body = decoded
	}
	target := "https://" + event.RequestContext.DomainName + event.RawPath
	if event.RawQueryString != "" {
		target += "?" + event.RawQueryString
	}
	req, err := http.NewRequestWithContext(ctx, event.RequestContext.HTTP.Method, target, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("awslambda: request: %w", err)
	}
	for name, value := range event.Headers {
		// Function URLs join repeated headers with commas, as HTTP allows.
		req.Header.Set(name, value)
	}
	if len(event.Cookies) > 0 {
		req.Header.Set("Cookie", strings.Join(event.Cookies, "; "))
	}
	req.Host = event.RequestContext.DomainName
	req.RemoteAddr = event.RequestContext.HTTP.SourceIP
	req.ContentLength = int64(len(body))
	return req, nil
}

func toResponse(rec *httptest.ResponseRecorder) events.LambdaFunctionURLResponse {
	resp := events.LambdaFunctionURLResponse{StatusCode: rec.Code, Headers: map[string]string{}}
	for name, values := range rec.Header() {
		if http.CanonicalHeaderKey(name) == "Set-Cookie" {
			resp.Cookies = append(resp.Cookies, values...)
			continue
		}
		resp.Headers[name] = strings.Join(values, ", ")
	}
	body := rec.Body.Bytes()
	if utf8.Valid(body) {
		resp.Body = string(body)
	} else {
		resp.Body, resp.IsBase64Encoded = base64.StdEncoding.EncodeToString(body), true
	}
	return resp
}

// Runner runs one task to its end; *relay.Relay is one.
type Runner interface {
	Run(ctx context.Context, id string) (*task.Task, error)
}

// SQS returns a handler for SQS batches. Each record's body is a task id.
// A run that fails is reported back by its message id: SQS makes that
// message visible again after the visibility timeout and, after the
// queue's maxReceiveCount, moves it to the dead-letter queue. A task that
// ran to an end, failed or not, is done: its message is deleted.
func SQS(runner Runner, log *slog.Logger, flush Flush) func(context.Context, events.SQSEvent) (events.SQSEventResponse, error) {
	return func(ctx context.Context, event events.SQSEvent) (events.SQSEventResponse, error) {
		defer flush(ctx)
		var resp events.SQSEventResponse
		for _, record := range event.Records {
			attempt := record.Attributes["ApproximateReceiveCount"]
			tsk, err := runner.Run(ctx, record.Body)
			if err != nil {
				log.WarnContext(ctx, "task run failed; SQS will deliver it again", "task_id", record.Body, "attempt", attempt, "err", err)
				resp.BatchItemFailures = append(resp.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: record.MessageId})
				continue
			}
			log.DebugContext(ctx, "task done", "task_id", record.Body, "attempt", attempt, "status", tsk.Status)
		}
		return resp, nil
	}
}
