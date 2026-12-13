# agentrelay recipes. The gate is `jst test gate`; CI's check `gate` runs `jst test ci`.
# Tools run pinned with `go run`, never @latest; move a pin by hand, checked at its source.

set shell := ["bash", "-euo", "pipefail", "-c"]

export GOCACHE := env("GOCACHE", home_directory() / ".cache/go-build")
export GOLANGCI_LINT_CACHE := env("GOLANGCI_LINT_CACHE", home_directory() / ".cache/golangci-lint")

golangci := "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0"
govulncheck := "golang.org/x/vuln/cmd/govulncheck@v1.11.0"
gosec := "github.com/securego/gosec/v2/cmd/gosec@v2.30.0"
goreleaser := "github.com/goreleaser/goreleaser/v2@v2.20.6"

# List the recipes.
default:
    @just --list --unsorted

# Build the binary into bin/, with the version from git.
build:
    go build -trimpath -ldflags "-s -w -X main.version=$(git describe --tags --always --dirty 2>/dev/null || echo dev)" -o bin/agentrelay ./cmd/agentrelay

# Run the server locally (text logs; debug level shows MCP methods); events in data/events.jsonl.
run *args:
    AGENTRELAY_LOG_FORMAT=text AGENTRELAY_LOG_LEVEL=debug go run ./cmd/agentrelay {{args}}

# Every test, with the race detector. Tests that need AWS carry the aws build tag and run by hand,
# never here.
test:
    go test -race -count=1 ./...

# Tests against the real Claude API (and Docker for the agent loop). By hand only:
# needs ANTHROPIC_API_KEY, costs a few cents per run.
test-anthropic:
    go test -race -count=1 -tags anthropic,docker -run Live -v ./internal/llm/anthropic ./internal/agent

# The DynamoDB and SQS adapters against real AWS. By hand only, after `just tf-apply`:
# needs AWS credentials (e.g. `aws login` and AWS_PROFILE=<your profile>); costs a fraction of a cent.
test-aws:
    AGENTRELAY_DYNAMODB_TABLE=$(terraform -chdir=infra/terraform output -raw table_name) \
      go test -race -count=1 -tags aws -run OnAWS -v ./internal/eventstore/dynamodb ./internal/queue/sqs

# The Fargate sandbox contract on real AWS. By hand only, after `just tf-apply` with
# sandbox_enabled=true and `just image-mirror`; starts ~20 Fargate tasks (about half a cent).
test-aws-sandbox:
    eval "$(terraform -chdir=infra/terraform output -json sandbox_env | python3 -c 'import json,sys; [print(f"export {k}={v}") for k,v in json.load(sys.stdin).items()]')" && \
      go test -race -count=1 -tags aws -run OnAWS -timeout 30m -v ./internal/sandbox/ecs

# The Lambda package: one linux/arm64 binary named bootstrap, zipped for Terraform.
lambda-build:
    mkdir -p dist/lambda
    CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -tags lambda.norpc -trimpath -ldflags "-s -w -X main.version=$(git describe --always --dirty)" -o dist/lambda/bootstrap ./cmd/agentrelay
    cd dist/lambda && rm -f ../agentrelay-lambda.zip && zip -q -X ../agentrelay-lambda.zip bootstrap

# Copy the pinned sandbox images (internal/sandbox/docker) into the project's ECR,
# linux/arm64 for Fargate. By hand, after the first apply; needs Docker and the AWS login.
image-mirror:
    #!/usr/bin/env bash
    set -euo pipefail
    registry=$(terraform -chdir=infra/terraform output -json sandbox_repositories | python3 -c 'import json,sys; print(next(iter(json.load(sys.stdin).values())).split("/")[0])')
    aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin "$registry"
    for lang in python node; do
      src=$(grep -o "\"$lang:[^\"]*@sha256:[0-9a-f]*\"" internal/sandbox/docker/docker.go | tr -d '"')
      dst=$(terraform -chdir=infra/terraform output -json sandbox_repositories | python3 -c "import json,sys; print(json.load(sys.stdin)['$lang'])")
      docker pull --platform linux/arm64 "$src"
      docker tag "$src" "$dst"
      docker push --platform linux/arm64 "$dst" # one platform (Docker 27+)
    done

# Terraform checks that need no AWS account: format, validate, lint.
tf-check:
    terraform -chdir=infra/terraform fmt -check -diff
    terraform -chdir=infra/terraform init -backend=false -input=false >/dev/null
    terraform -chdir=infra/terraform validate
    cd infra/terraform && tflint

# Plan and apply: run by hand with your AWS login (apply creates resources that cost money).
# Extra arguments go to plan, e.g. `just tf-plan -var sandbox_enabled=true`.
tf-plan *args: lambda-build
    terraform -chdir=infra/terraform init -input=false
    terraform -chdir=infra/terraform plan -out=agentrelay.tfplan {{args}}

tf-apply:
    terraform -chdir=infra/terraform apply agentrelay.tfplan

tf-destroy:
    terraform -chdir=infra/terraform destroy

jaeger_image := "jaegertracing/jaeger:2.23.0@sha256:3823829974ccfc2485d2e48b165579091f32295022ae80ca49704e2f4834116e"

# Start Jaeger (UI on :16686, OTLP/HTTP on :4318), in the background until `just jaeger-stop`.
# Then: OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 just run
jaeger:
    docker run -d --rm --name agentrelay-jaeger -p 127.0.0.1:16686:16686 -p 127.0.0.1:4318:4318 {{jaeger_image}}
    @echo "Jaeger UI: http://127.0.0.1:16686"

# Stop the Jaeger container.
jaeger-stop:
    docker stop agentrelay-jaeger

# Pull the pinned sandbox images (the docker adapter never pulls on its own).
sandbox-pull:
    grep -oE '[a-z]+:[0-9.]+-alpine@sha256:[0-9a-f]{64}' internal/sandbox/docker/docker.go | xargs -n1 docker pull

# The sandbox contract against a real docker daemon (not in the gate: it needs the images).
test-docker: sandbox-pull
    go test -race -count=1 -tags docker ./internal/sandbox/docker ./internal/sandbox/ecs ./cmd/agentrelay

# The same tests as JSON: the jackstay scope x-go reads and counts them.
test-json:
    go test -race -count=1 -json ./...

# Formatting, module tidiness, vet, golangci-lint and the cross-builds; no tests.
check:
    test -z "$(gofmt -l .)" || { gofmt -l .; echo 'FAILED: gofmt'; exit 1; }
    go mod tidy -diff || { echo 'FAILED: go mod tidy'; exit 1; }
    go vet -tags aws,docker ./...
    go run {{golangci}} run --build-tags aws,docker ./...
    just cross

# Build and vet for every supported OS and CPU: the demo runs on Windows, Linux and macOS.
cross:
    for target in windows/amd64 windows/arm64 linux/amd64 linux/arm64 darwin/amd64 darwin/arm64; do \
        GOOS=${target%/*} GOARCH=${target#*/} go build -o /dev/null ./... || { echo "FAILED: build $target"; exit 1; }; \
        GOOS=${target%/*} GOARCH=${target#*/} go vet ./... || { echo "FAILED: vet $target"; exit 1; }; \
    done

# Known vulnerabilities in called code, and gosec at high severity.
security:
    go run {{govulncheck}} ./...
    go run {{gosec}} -quiet -severity high -confidence medium -exclude-dir=.claude ./...

# Fuzz one target for a while: just fuzz FuzzLoad ./internal/config 30s
fuzz target package time="30s":
    go test -run '^$' -fuzz '^{{target}}$' -fuzztime {{time}} {{package}}

# Check the GoReleaser configuration.
release-check:
    go run {{goreleaser}} check

# Build every release archive into dist/ without publishing (with a v* tag on HEAD, or
# GORELEASER_CURRENT_TAG=v0.1.0 when other tags confuse GoReleaser's guess).
release-snapshot:
    go run {{goreleaser}} release --snapshot --clean

# Secrets in every commit of the history, before a push (by hand; needs gitleaks 8.x installed).
# Test fixtures that look like tokens carry a gitleaks:allow comment.
publish-check:
    gitleaks git --redact --no-banner .

# Replay benchmark with a CPU profile; opens pprof in the browser.
bench:
    go test ./internal/task -run='^$' -bench=Replay -benchmem -cpuprofile=cpu.prof
    go tool pprof -http=:0 cpu.prof

# Register the local server with Claude Code (user scope).
mcp-add:
    claude mcp add --transport http agentrelay http://127.0.0.1:8080/mcp

# The gate, as CI runs it: lint, tests, security.
gate:
    jst test gate
