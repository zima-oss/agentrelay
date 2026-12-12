// Package anthropic is the llm.Model adapter for the Claude API, through
// the official Go SDK.
//
// Key hygiene, all checked by tests:
//   - the key comes only from Options (config reads ANTHROPIC_API_KEY);
//     the SDK's own environment lookups are switched off, so a stray
//     ANTHROPIC_BASE_URL or ANTHROPIC_CUSTOM_HEADERS cannot redirect it;
//   - the key travels only over https, and redirects are refused. The SDK
//     sends it as "Authorization: Bearer"; Go's http.Client keeps that
//     header on a redirect to the same host or a subdomain, even one
//     from https down to plain http;
//   - spans carry the model, token counts and the stop reason, never the
//     request, its headers or the prompt.
package anthropic

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"
	"github.com/anthropics/anthropic-sdk-go/v2/packages/param"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/zima-oss/agentrelay/internal/llm"
)

// Defaults.
const (
	DefaultBaseURL = "https://api.anthropic.com"
	DefaultModel   = "claude-opus-5-5"
	// DefaultMaxTokens fits a program and a short answer. Without streaming
	// the SDK refuses requests it expects to take over 10 minutes; 8000
	// stays well under that. There is no per-attempt timeout: the caller's
	// ctx (the task deadline) bounds the call, retries included, so a slow
	// answer is not cut, retried and paid for twice.
	DefaultMaxTokens = 8000
)

// ErrInsecure is returned for a base URL or a request that is not https.
var ErrInsecure = errors.New("anthropic: only https is allowed")

// ErrRedirect is returned when the API answers with a redirect: it is not
// followed, so the key is never sent to the redirect's target.
var ErrRedirect = errors.New("anthropic: redirect refused")

// Options configure the adapter.
type Options struct {
	APIKey  string // required
	Model   string // default DefaultModel
	BaseURL string // default DefaultBaseURL; must be https
	// Effort is the output_config.effort ("low".."max"). Claude Opus 5.5
	// defaults to "medium"; it is set explicitly so the choice is visible.
	Effort string
	// Transport is the HTTP transport, for tests (an httptest TLS server's).
	// The adapter wraps it so that it still refuses http and redirects.
	Transport http.RoundTripper
	Tracer    trace.Tracer // default: no-op
}

// Model is the Claude API as an llm.Model.
type Model struct {
	client anthropic.Client
	model  string
	effort anthropic.BetaOutputConfigEffort
	tracer trace.Tracer
}

// New checks opts and builds the adapter. It makes no request.
func New(opts Options) (*Model, error) {
	if opts.APIKey == "" {
		return nil, errors.New("anthropic: no API key")
	}
	base := cmp.Or(opts.BaseURL, DefaultBaseURL)
	parsed, err := url.Parse(base)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		// The URL itself is left out of the message: it could hold a password.
		return nil, fmt.Errorf("%w: base URL must be https://host[/path]", ErrInsecure)
	}
	transport := opts.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	httpClient := &http.Client{
		Transport:     httpsOnly{next: transport},
		CheckRedirect: func(*http.Request, []*http.Request) error { return ErrRedirect },
	}
	tracer := opts.Tracer
	if tracer == nil {
		tracer = noop.NewTracerProvider().Tracer("")
	}
	return &Model{
		client: anthropic.NewClient(
			option.WithoutEnvironmentDefaults(), // no env lookups: everything comes from opts
			option.WithAPIKey(opts.APIKey),
			option.WithBaseURL(base),
			option.WithHTTPClient(httpClient),
			option.WithMaxRetries(2),
			// The SDK's own spans follow the otel globals and env settings
			// that can put prompts in them; this adapter makes its own.
			option.WithoutOpenTelemetry(),
		),
		model:  cmp.Or(opts.Model, DefaultModel),
		effort: anthropic.BetaOutputConfigEffort(cmp.Or(opts.Effort, "medium")),
		tracer: tracer,
	}, nil
}

// httpsOnly refuses any request that is not https, whatever the URL.
type httpsOnly struct{ next http.RoundTripper }

func (t httpsOnly) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		return nil, ErrInsecure
	}
	resp, err := t.next.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("anthropic transport: %w", err)
	}
	return resp, nil
}

// Complete sends one Messages API request.
func (m *Model) Complete(ctx context.Context, req llm.Request) (resp llm.Response, err error) {
	// OpenTelemetry GenAI conventions: "chat <model>" with gen_ai.* attributes.
	ctx, span := m.tracer.Start(ctx, "chat "+m.model, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(
		attribute.String("gen_ai.operation.name", "chat"),
		attribute.String("gen_ai.provider.name", "anthropic"),
		attribute.String("gen_ai.request.model", m.model)))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

	params, err := m.params(req)
	if err != nil {
		return llm.Response{}, err
	}
	msg, err := m.client.Beta.Messages.New(ctx, params)
	if err != nil {
		return llm.Response{}, classify(ctx, err)
	}
	resp = fromMessage(msg)
	span.SetAttributes(
		attribute.String("gen_ai.response.model", string(msg.Model)),
		attribute.StringSlice("gen_ai.response.finish_reasons", []string{string(msg.StopReason)}),
		attribute.Int64("gen_ai.usage.input_tokens", resp.Usage.InputTokens),
		attribute.Int64("gen_ai.usage.output_tokens", resp.Usage.OutputTokens))
	return resp, nil
}

func (m *Model) params(req llm.Request) (anthropic.BetaMessageNewParams, error) {
	params := anthropic.BetaMessageNewParams{
		Model:     m.model,
		MaxTokens: int64(cmp.Or(req.MaxTokens, DefaultMaxTokens)),
		// Thinking is left unset: on Claude Opus 5.5 it is always on
		// (adaptive); effort is the one control.
		OutputConfig: anthropic.BetaOutputConfigParam{Effort: m.effort},
		// A refusal is re-served by a fallback model the API picks for the
		// refusal's category, within the same call.
		Fallbacks: anthropic.BetaFallbacksParamOfDefault(),
		Betas:     []anthropic.AnthropicBeta{anthropic.AnthropicBetaServerSideFallback2026_07_01},
	}
	if req.System != "" {
		params.System = []anthropic.BetaTextBlockParam{{Text: req.System}}
	}
	for _, tool := range req.Tools {
		schema := param.Override[anthropic.BetaToolInputSchemaParam](tool.Schema)
		params.Tools = append(params.Tools, anthropic.BetaToolUnionParam{OfTool: &anthropic.BetaToolParam{
			Name: tool.Name, Description: anthropic.String(tool.Description), InputSchema: schema,
		}})
	}
	for index, msg := range req.Messages {
		converted, err := toParam(msg)
		if err != nil {
			return params, fmt.Errorf("message %d: %w", index, err)
		}
		params.Messages = append(params.Messages, converted)
	}
	return params, nil
}

// toParam converts one message. An assistant message this adapter returned
// goes back in its native form, byte for byte what the API sent.
func toParam(msg llm.Message) (anthropic.BetaMessageParam, error) {
	if native, ok := msg.Native.(anthropic.BetaMessageParam); ok {
		return native, nil
	}
	blocks := make([]anthropic.BetaContentBlockParamUnion, 0, len(msg.Blocks))
	for _, block := range msg.Blocks {
		switch block.Kind {
		case llm.Text:
			blocks = append(blocks, anthropic.NewBetaTextBlock(block.Text))
		case llm.ToolUse:
			blocks = append(blocks, anthropic.NewBetaToolUseBlock(block.ID, json.RawMessage(block.Input), block.Name))
		case llm.ToolResult:
			blocks = append(blocks, anthropic.NewBetaToolResultBlock(block.ID, block.Text, block.IsError))
		default:
			return anthropic.BetaMessageParam{}, fmt.Errorf("%w: block kind %q has no native form", llm.ErrBadRequest, block.Kind)
		}
	}
	switch msg.Role {
	case llm.User:
		return anthropic.NewBetaUserMessage(blocks...), nil
	case llm.Assistant:
		return anthropic.BetaMessageParam{OfAssistant: &anthropic.BetaAssistantMessageParam{Content: blocks}}, nil
	default:
		return anthropic.BetaMessageParam{}, fmt.Errorf("%w: role %q", llm.ErrBadRequest, msg.Role)
	}
}

func fromMessage(msg *anthropic.BetaMessage) llm.Response {
	resp := llm.Response{
		Stop:   llm.StopReason(msg.StopReason),
		Usage:  llm.Usage{InputTokens: msg.Usage.InputTokens, OutputTokens: msg.Usage.OutputTokens},
		Native: msg.ToParam(),
	}
	for _, block := range msg.Content {
		switch variant := block.AsAny().(type) {
		case anthropic.BetaTextBlock:
			resp.Blocks = append(resp.Blocks, llm.Block{Kind: llm.Text, Text: variant.Text})
		case anthropic.BetaToolUseBlock:
			resp.Blocks = append(resp.Blocks, llm.Block{
				Kind: llm.ToolUse, ID: variant.ID, Name: variant.Name, Input: json.RawMessage(variant.JSON.Input.Raw()),
			})
		default:
			resp.Blocks = append(resp.Blocks, llm.Block{Kind: llm.Other})
		}
	}
	return resp
}

// classify maps an SDK error onto the port's errors, keeping the original
// in the chain for errors.As.
func classify(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("anthropic: %w", errors.Join(ctxErr, err))
	}
	var apiErr *anthropic.Error
	if errors.As(err, &apiErr) {
		switch {
		case apiErr.StatusCode == http.StatusUnauthorized || apiErr.StatusCode == http.StatusPaymentRequired:
			return fmt.Errorf("%w: %w", llm.ErrAuth, err)
		case apiErr.StatusCode == http.StatusTooManyRequests || apiErr.StatusCode >= 500 ||
			apiErr.StatusCode == http.StatusRequestTimeout || apiErr.StatusCode == http.StatusConflict:
			return fmt.Errorf("%w: %w", llm.ErrUnavailable, err)
		case apiErr.StatusCode >= 400:
			return fmt.Errorf("%w: %w", llm.ErrBadRequest, err)
		}
	}
	if errors.Is(err, ErrInsecure) || errors.Is(err, ErrRedirect) {
		return fmt.Errorf("%w: %w", llm.ErrBadRequest, err)
	}
	return fmt.Errorf("%w: %w", llm.ErrUnavailable, err)
}
