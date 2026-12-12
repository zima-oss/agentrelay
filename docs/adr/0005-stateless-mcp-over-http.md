# 5. MCP over stateless Streamable HTTP

Date: 2026-12-11. Status: accepted.

## Context

The MCP server must work locally for Claude Code now and on
Lambda behind a Function URL. Lambda instances share no memory, so per-session server state
would break as soon as two requests land on different instances.

## Decision

Use the official Go SDK (`github.com/modelcontextprotocol/go-sdk`, v1.9.1) with
`StreamableHTTPOptions{Stateless: true, JSONResponse: true}`. All state lives in
the event store. The MCP tools manage tasks (`submit_task`, `get_task`,
`get_task_events`, `list_relay_tools`); the tools a task runs are a separate
registry, so new relay tools need no MCP change.

## Consequences

- Any instance can serve any request; nothing to sticky-route.
- The server cannot send requests to the client (sampling, elicitation) and
  `GET /mcp` returns 405. None of the tools needs that.
- `submit_task` answers when the task ends. Long tasks will move to "submit
  returns at once, poll `get_task`" when SQS workers arrive.
