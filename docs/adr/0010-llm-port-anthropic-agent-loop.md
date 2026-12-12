# 10. LLM port, the Claude API adapter, and a bounded agent loop

Date: 2026-12-12. Status: accepted.

## Context

The `solve` tool: an agent gets a task in plain words and writes the code. The real model is
Claude through the Anthropic API (Bedrock is on the roadmap). The loop must run in this
service, through our sandbox port, our journal and our traces: that is the point of the
experiment. The key must never reach a log, a trace or a plain-http connection.

## Decision

- **Port `internal/llm`**: our own types (`Request`, `Message`, `Block`, `Response`,
  `StopReason`, `Usage`) and one method, `Complete`. Errors: `ErrBadRequest`, `ErrUnavailable`,
  `ErrAuth`; a refusal is a stop reason, not an error. The agent and its tests never import a
  vendor SDK. Adapters: `llmtest.Script` (scripted replies, records requests) and `anthropic`.
- **Adapter `anthropic`** on the official Go SDK `github.com/anthropics/anthropic-sdk-go/v2`
  (v2.21.0): the reason for the new dependency is that it is the provider's own client
  (retries with backoff, typed errors, the API's types). Model `claude-opus-5-5` by default
  (`AGENTRELAY_MODEL`), effort `medium` set explicitly, thinking left on (it is always on for
  this model). The beta Messages endpoint with server-side refusal fallbacks
  (`fallbacks: "default"`): a declined request is re-served by a fallback model in the same
  call. Assistant turns go back to the API in the SDK's own form (`Message.Native`), so
  thinking blocks are returned unchanged, as the model requires.
- **Key hygiene.**
  - `config.Secret` prints as `[REDACTED]` in fmt, slog, JSON and text.
  - `Reveal()` is called once, in `main`, to hand the key to the adapter.
  - The adapter switches off the SDK's environment lookups (`WithoutEnvironmentDefaults`):
    a stray `ANTHROPIC_BASE_URL` or `ANTHROPIC_CUSTOM_HEADERS` cannot redirect the key.
  - The base URL must be https (checked in config and in the adapter), and a transport
    refuses any non-https request.
  - Redirects are refused, because Go keeps the `Authorization` header on a redirect to the
    same host, even from https down to http.
  - Spans carry the model, the token counts and the stop reason, never headers or prompts.
  - Tests check each of these.
- **Agent loop `internal/agent`**, a manual tool-use loop rather than the SDK's tool runner:
  - The model gets one tool, `run_code`, and writes a program.
  - The sandbox runs it. A non-zero exit, a timeout or bad input goes back as an `is_error`
    tool result for the model to fix.
  - At most `AGENTRELAY_AGENT_RUNS` runs (default 3); bad input counts as a run, so the loop
    is bounded whatever the model does.
  - Outcomes: answered, out_of_runs, refused, cut.
  - Only a model or sandbox failure is an error.
  - A manual loop keeps every step on our ports and spans and the bound in our hands.
    Managed Agents would host the loop and the sandbox for us, which is the part this
    project exists to build.
- **Relay tool `solve`**, a one-call task like `run_code`. The task's event journal records
  the arguments and the result: the answer, every run's code and output, the turns and the
  token usage. The full conversation is not stored. Tools may carry a `Timeout`, and a task
  gets the largest timeout among its calls' tools (`solve`: 5 minutes; the default stays
  30 s). The tool is registered only when `ANTHROPIC_API_KEY` is set.
- **Real-API tests** live behind the `anthropic` build tag, run by hand (`just test-anthropic`);
  the gate never calls the API.

## Consequences

- At-least-once: a solve interrupted by a shutdown runs again from the start on resume and
  pays for its model calls again. Acceptable for a demo; journaling each turn would fix it.
- On AWS the key comes from Secrets Manager into the same `ANTHROPIC_API_KEY`; the code
  does not change.
- A task with a `solve` call holds its worker for up to 5 minutes. `AGENTRELAY_WORKERS` solves
  at once would hold every worker and spend tokens on each. Accepted for a single-user local
  demo. A separate limit for `solve` (a semaphore in the tool) is the fix when it is shared.
- No per-attempt request timeout and `max_tokens` 8000: the task deadline bounds each call,
  retries included, so a slow answer is not cut off, retried and paid for twice.
- The port is narrow (text, tool use, tool results). Streaming, images and caching are not in
  it until something needs them.
