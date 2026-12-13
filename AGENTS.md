# agentrelay: instructions for coding agents

agentrelay is developed with AI assistance (Claude Code). This file holds the rules every change
follows, whoever writes it. What the project is: [README.md](README.md); why it is built this
way: [docs/adr](docs/adr).

## Rules

- Code, comments, docs and commit messages in English. Conventional commit subjects.
- The gate is `jst test gate` (the same scopes CI's required check `gate` runs with
  `jst test ci`). Run it before every commit that changes code; only `passed` is a pass.
- Every fix comes with the test that failed without it. Tests run with `-race`; no test depends
  on timing.
- Errors are wrapped with `%w` and a short context; callers use `errors.Is` / `errors.As`.
- Logging is `log/slog`, passed in as a value; no global logger, no other logging library.
- No `os.Exit` and no `panic` below `main` (a `panic` only for a programming error at start-up).
- A new dependency needs a reason in the commit message; prefer the standard library.
- Ports (event store, queue, sandbox, LLM) have contract suites; a new adapter passes the same
  suite. Tests that need Docker, AWS or the Claude API sit behind build tags and run by hand.
- GitHub Actions: GitHub-owned actions only, pinned to a full commit SHA with a `# vX.Y.Z`
  comment. Tool versions are pinned in the justfile and moved by hand.
- AWS: Terraform only, `us-east-1`, every resource tagged `project=agentrelay`, log retention
  7 days, no NAT gateway, load balancer or always-on container, no long-lived access keys.
  `terraform apply` and anything else that costs money is run by a person, never by an agent.
- Pushing, tagging and releasing are done by a person.
- A design decision with a real trade-off gets an ADR in `docs/adr/`; user-visible changes go
  in `CHANGELOG.md`.

## Commands

```bash
jst test gate    # what CI runs: just check, just test-json, just security, a 20 s fuzz
just test        # go test -race without jackstay
just run         # local server on 127.0.0.1:8080, events in data/events.jsonl
just test-docker # sandbox contract + e2e against real Docker (by hand; pulls pinned images)
just fuzz FuzzDecode ./internal/task 30s
just bench       # replay benchmark
just test-anthropic   # real Claude API tests (by hand: needs ANTHROPIC_API_KEY, costs cents)
just tf-check         # terraform fmt, validate, tflint (no AWS account needed)
just test-aws         # DynamoDB + SQS contracts on real AWS (by hand, after an apply)
just lambda-build     # the Lambda zip (linux/arm64 bootstrap) in dist/
just image-mirror     # pinned sandbox images into the project's ECR (by hand, after an apply)
just test-aws-sandbox # sandbox contract on real Fargate (by hand; needs sandbox_enabled=true)
just release-check    # goreleaser check
just release-snapshot # every release archive into dist/, nothing published
just publish-check    # gitleaks over the whole history (needs gitleaks installed)
```

Tests run through [jackstay](https://github.com/zima-oss/jackstay): `jackstay.json` declares the
scopes and `ci/profile/` is the adoption profile (exported to `ci/jackstay-profile.json`).
Instead of `go test`, run `jst test SCOPE` (`jst test list` names them); after a failure,
`jst test last` shows the output again.
