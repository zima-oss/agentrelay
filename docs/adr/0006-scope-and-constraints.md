# 6. Scope: one end-to-end scenario, and the constraints it is built to

Date: 2026-12-12. Status: accepted.

## Context

A service like this invites a matrix of adapters: several stores, queues, runners, models and
external interfaces, each half-finished. What the project is meant to show is narrower: an agent
gets a task and writes code, the service runs it in a sandbox, the history is an event journal
that survives restarts, it is all visible in traces, and the same code runs locally and on AWS.
The AWS side is paid for by one person, so it also needs a cost ceiling that holds by
construction, not by discipline.

## Decision

- At most two adapters per port, one contract suite per port:
  event store `file` (+ `memory` for tests) and `dynamodb`; queue `inproc` and `sqs`; runner
  `docker` (no network; the default on Windows, Linux and macOS) and `ecs` (Fargate `RunTask`),
  with a `process` runner only inside tests; LLM `fake` and one real model; traces through the
  OpenTelemetry SDK with one OTLP exporter config (Jaeger locally, X-Ray on AWS).
- Run modes `local` and AWS (Lambda). No compose emulators: the AWS adapters' suites run by hand
  behind `//go:build aws` against a real test table and queue.
- One external interface for agents: MCP over Streamable HTTP. It is what AI tools speak, and its
  stateless mode runs on Lambda behind a Function URL. The HTTP JSON API stays as built but gets
  no new features.
- Kept as real improvements over a bare server: the Host allow-list and cross-origin guard
  (`internal/httpserver`), pinned tool versions, pinned SHA-256 for the tools CI downloads.
- AWS constraints: Terraform only; one region (`us-east-1`); every resource tagged
  `project=agentrelay`; no NAT gateway, no load balancer, no always-on container or service;
  CloudWatch log retention 7 days; no long-lived access keys (`aws login` for people, IAM roles
  for the functions); an optional monthly budget alert. Anything that costs money is applied by
  a person, never by CI.
- Everything else (PostgreSQL, A2A, compose emulators, a local model, microVM sandboxes) is in
  the README's roadmap.

## Consequences

- Fewer moving parts: each feature lands as a working slice with its contract suite.
- `just check` vets and lints with the `aws` build tag, so the tagged suites compile in the gate;
  `just test` runs without it.
- The idle cost is about $0.41 a month; the sandbox's VPC endpoints, the one hourly cost, exist
  only while `sandbox_enabled = true`.
- Without emulators, the AWS adapters are proven on fakes in CI and on real AWS only by hand.
