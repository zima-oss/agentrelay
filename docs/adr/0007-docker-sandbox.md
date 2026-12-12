# 7. Run untrusted code in throwaway Docker containers through the CLI

Date: 2026-12-12. Status: accepted.

## Context

`run_code` runs code an agent wrote. The code is untrusted: it may loop forever, print gigabytes,
fill the disk, fork, or try the network. It must run the same way on macOS, Windows and Linux,
and on AWS (Fargate `RunTask`, ADR 0012). Python and Node cover most snippets an agent writes.

## Decision

- A port `internal/sandbox`: `Runner.Run(ctx, Request) (Result, error)`. The code's own
  outcome (exit code, timeout, truncated output) is a `Result`; an `error` means the code did
  not run (bad request, broken sandbox, caller gone). One contract suite (`sandboxtest.Contract`)
  checks every adapter; `Isolated` adds the cases only a real sandbox passes.
- The `docker` adapter calls the docker CLI with `os/exec`, not the Docker Engine Go SDK: no new
  dependency (the SDK pulls in dozens of modules), the same command works with Docker Desktop
  and Engine, and the whole isolation policy is one readable argument list (`docker.Args`).
- Per run: a fresh container (`--rm`), `--network none`, `--read-only` with a 16 MB `/tmp`
  tmpfs, `--user 65534:65534`, `--cap-drop ALL`, `no-new-privileges`, `--pids-limit 64`,
  256 MB memory without swap, one CPU, code on stdin. On timeout the container is removed with
  `docker rm --force` by name: killing the client alone leaves it running.
- One image per language, pinned by digest; `--pull never`, images come from `just
  sandbox-pull`, so a pull never eats a run's timeout.
- The process runner (plain child process) lives in `sandboxtest` and is used only by tests, so
  the contract runs in the gate without Docker. The Docker contract and an end-to-end MCP test
  carry the build tag `docker` and run with `just test-docker`.
- `run_code` is an ordinary relay tool: a code run is a task with one call, recorded as events,
  idempotent by key, resumed like any other call.

## Consequences

- Containers share the host kernel: a kernel exploit escapes. gVisor or microVMs (Firecracker)
  close that; they are on the README "Later" list. On AWS, Fargate gives each task its own VM.
- Container start costs ~0.2 s per run. Fine for an agent loop; a pool of warm containers is
  not needed now.
- Exit code 125 is read as "docker failed", so user code that exits with 125 is reported as a
  sandbox error. Rare and documented.
- The gate does not prove the Docker isolation; `just test-docker` does, by hand, before a
  change to `internal/sandbox/docker` is committed.
