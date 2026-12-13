# 13. Releases: GoReleaser, third-party licenses, a release workflow

Date: 2026-12-13. Status: accepted.

## Context

agentrelay is published at `github.com/zima-oss/agentrelay` with binaries, so someone can try it
without a Go toolchain. Only GitHub-owned actions are allowed in CI (pinned to SHAs), a release
must come from a commit that already passed the gate, and nothing should be published that
cannot be traced back to that commit. The GitHub side (the repository, its rulesets, the
`release` environment that takes only `v*` tags and needs a reviewer's approval) is managed as
code outside this repository.

## Decision

- **GoReleaser v2, run with `go run` at a pinned version**, not through a third-party action.
  Linux, macOS and Windows on amd64 and arm64; zip for Windows, tar.gz elsewhere. The version
  goes into `main.version` with `-X`.
- **Third-party licenses in every archive.** MIT, BSD and Apache-2.0 ask that the license text
  goes with the binary. `scripts/third-party-licenses.sh` lists the modules compiled into
  `cmd/agentrelay` (`go list -deps`, the union over three platforms) and copies their license and
  notice files; a module without one fails the release.
- **The workflow publishes, not GoReleaser.** `release.yml` runs on a `v*` tag in the `release`
  environment. It checks that the tag is annotated, on `main` and has a section in
  `CHANGELOG.md`; that `gate.yml` already passed on the commit; then GoReleaser builds with
  `--skip=publish`, `actions/attest` records build provenance for the archives, and
  `gh release create --verify-tag` publishes them with the changelog section as notes. A tag that
  already has a release is refused: a release is never redone. The job's only write permissions
  are `contents` (the release), `id-token` and `attestations` (the provenance).
- **A publish check**: `just publish-check` runs gitleaks over every commit. The only hits are
  fake tokens in a test table, marked `gitleaks:allow` on their lines.

## Consequences

- Anyone can check an archive with `gh attestation verify <archive> -R zima-oss/agentrelay`.
- A release needs two people-steps: pushing the tag and approving the `release` environment.
- The macOS binaries are not signed: that needs an Apple Developer ID in the release
  environment. macOS may refuse to start a downloaded unsigned binary
  (`xattr -d com.apple.quarantine agentrelay`, or `go install`).
