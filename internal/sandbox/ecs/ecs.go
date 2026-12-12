// Package ecs is the sandbox.Runner adapter on AWS Fargate: one ECS task
// per run, started with RunTask and gone when the code ends. Nothing runs
// (or costs) between runs.
//
// How a run travels:
//
//   - The code and the timeout go in the task's environment
//     (AGENTRELAY_CODE, AGENTRELAY_TIMEOUT), the wrapper script in its
//     command, both as RunTask overrides. ECS allows 8192 characters of
//     overrides, JSON included, so code is capped well below the local
//     sandbox's 64 KiB (MaxCode); a longer program is a bad request.
//   - The wrapper runs the interpreter under `timeout -s KILL`, keeps
//     stdout and stderr apart in a private directory, then prints them
//     base64-encoded in 8000-character lines tagged "out:" and "err:", and
//     a last line "agentrelay:rc:<exit code>:<seconds>:<out bytes>:<err
//     bytes>". Docker splits log lines at 16 KB, so short tagged lines
//     survive the trip through the awslogs driver intact; the byte counts
//     tell a complete output from one with a line still missing.
//   - The runner polls DescribeTasks until the task stops, then reads the
//     task's log stream from CloudWatch Logs and rebuilds the Result.
//
// Isolation comes from the task definition and the network, both made by
// Terraform: a subnet with no route out, a security group that reaches
// only the VPC endpoints for ECR and Logs and S3's prefix list, no task
// role (the code holds no AWS credentials), user 65534 with no
// capabilities. Two differences from the docker adapter (ADR 0012): the
// root file system is not read-only (as 65534 only world-writable
// directories such as /tmp are), and DNS queries reach the VPC resolver,
// which answers public names; no connection can follow, but a name lookup
// itself can carry data out.
package ecs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	"github.com/aws/aws-sdk-go-v2/service/ecs/types"

	"github.com/zima-oss/agentrelay/internal/sandbox"
)

// MaxOverrides is ECS's limit on a RunTask's overrides, JSON included.
const MaxOverrides = 8192

// Container is the container name in both task definitions.
const Container = "sandbox"

// StreamPrefix is the awslogs-stream-prefix in the task definitions: a
// task's stream is StreamPrefix/Container/<task id>.
const StreamPrefix = "run"

// ErrUnavailable means Fargate could not run the code: no capacity, an
// image that would not pull, a task that stopped without an exit code. The
// code itself was not at fault.
var ErrUnavailable = errors.New("fargate sandbox unavailable")

// wrapper is the task's command, as `sh -c wrapper sh <interpreter...>`.
// It keeps one more byte than the cap of each stream, so the runner can
// tell a stream that was cut.
const wrapper = `d=$(mktemp -d) && cd /tmp || exit 120
start=$(date +%s)
timeout -s KILL "$AGENTRELAY_TIMEOUT" "$@" >"$d/out" 2>"$d/err"
rc=$?
took=$(($(date +%s) - start))
for s in out err; do
  head -c 65537 "$d/$s" >"$d/$s.cut"
  base64 -w 0 "$d/$s.cut" | fold -w 8000 | sed "s/^/$s:/"
  echo
done
echo "agentrelay:rc:$rc:$took:$(wc -c <"$d/out.cut"):$(wc -c <"$d/err.cut")"`

// interpreters run the code given in AGENTRELAY_CODE.
var interpreters = map[sandbox.Language][]string{
	sandbox.Python: {"python", "-c", `exec(__import__("os").environ["AGENTRELAY_CODE"])`},
	sandbox.Node:   {"node", "-e", `eval(process.env.AGENTRELAY_CODE)`},
}

// TasksAPI and LogsAPI are the calls the runner makes; the SDK clients have them.
type TasksAPI interface {
	RunTask(ctx context.Context, in *ecs.RunTaskInput, opts ...func(*ecs.Options)) (*ecs.RunTaskOutput, error)
	DescribeTasks(ctx context.Context, in *ecs.DescribeTasksInput, opts ...func(*ecs.Options)) (*ecs.DescribeTasksOutput, error)
	StopTask(ctx context.Context, in *ecs.StopTaskInput, opts ...func(*ecs.Options)) (*ecs.StopTaskOutput, error)
}

// LogsAPI reads a task's output.
type LogsAPI interface {
	GetLogEvents(ctx context.Context, in *cloudwatchlogs.GetLogEventsInput, opts ...func(*cloudwatchlogs.Options)) (*cloudwatchlogs.GetLogEventsOutput, error)
}

// Options configure a Runner. Everything but Pause comes from Terraform.
type Options struct {
	ECS             TasksAPI
	Logs            LogsAPI
	Cluster         string
	TaskDefinitions map[sandbox.Language]string // family or ARN per language
	Subnets         []string
	SecurityGroup   string
	LogGroup        string
	// Pause waits between polls (attempt counts from 1); the default waits
	// 2 s, a Fargate task takes tens of seconds to start. Tests pass one
	// that returns at once.
	Pause func(ctx context.Context, attempt int) error
}

// Runner runs code on Fargate.
type Runner struct{ opts Options }

// New checks the options.
func New(opts Options) (*Runner, error) {
	if opts.ECS == nil || opts.Logs == nil || opts.Cluster == "" || len(opts.Subnets) == 0 ||
		opts.SecurityGroup == "" || opts.LogGroup == "" {
		return nil, errors.New("ecs runner: ECS, Logs, Cluster, Subnets, SecurityGroup and LogGroup are required")
	}
	for _, lang := range sandbox.Languages {
		if opts.TaskDefinitions[lang] == "" {
			return nil, fmt.Errorf("ecs runner: no task definition for %s", lang)
		}
	}
	if opts.Pause == nil {
		opts.Pause = pause
	}
	return &Runner{opts: opts}, nil
}

// Run starts a task, waits for it to stop and returns its output.
func (r *Runner) Run(ctx context.Context, req sandbox.Request) (sandbox.Result, error) {
	req, err := sandbox.Check(req)
	if err != nil {
		return sandbox.Result{}, err
	}
	overrides := r.overrides(req)
	if size := overridesSize(overrides); size > MaxOverrides {
		return sandbox.Result{}, fmt.Errorf("%w: code too long for the Fargate sandbox (%d characters of overrides, at most %d; about 7 KB of code)",
			sandbox.ErrBadRequest, size, MaxOverrides)
	}
	started, err := r.opts.ECS.RunTask(ctx, &ecs.RunTaskInput{
		Cluster:        &r.opts.Cluster,
		TaskDefinition: aws.String(r.opts.TaskDefinitions[req.Language]),
		LaunchType:     types.LaunchTypeFargate,
		Count:          aws.Int32(1),
		StartedBy:      aws.String("agentrelay"),
		NetworkConfiguration: &types.NetworkConfiguration{AwsvpcConfiguration: &types.AwsVpcConfiguration{
			Subnets: r.opts.Subnets, SecurityGroups: []string{r.opts.SecurityGroup},
			AssignPublicIp: types.AssignPublicIpDisabled,
		}},
		Overrides: overrides,
	})
	if err != nil {
		if ctx.Err() != nil {
			return sandbox.Result{}, wrap(ctx, "run task", err)
		}
		return sandbox.Result{}, fmt.Errorf("%w: run task: %w", ErrUnavailable, err)
	}
	if len(started.Tasks) != 1 {
		reason := "no task started"
		if len(started.Failures) > 0 {
			reason = aws.ToString(started.Failures[0].Reason)
		}
		return sandbox.Result{}, fmt.Errorf("%w: %s", ErrUnavailable, reason)
	}
	taskARN := aws.ToString(started.Tasks[0].TaskArn)
	stopped, err := r.wait(ctx, taskARN)
	if err != nil {
		r.stop(ctx, taskARN)
		return sandbox.Result{}, err
	}
	if len(stopped.Containers) == 0 || stopped.Containers[0].ExitCode == nil {
		return sandbox.Result{}, fmt.Errorf("%w: task stopped without an exit code: %s", ErrUnavailable, aws.ToString(stopped.StoppedReason))
	}
	return r.result(ctx, taskARN, req.Timeout)
}

func (r *Runner) overrides(req sandbox.Request) *types.TaskOverride {
	command := append([]string{"sh", "-c", wrapper, "sh"}, interpreters[req.Language]...)
	return &types.TaskOverride{ContainerOverrides: []types.ContainerOverride{{
		Name:    aws.String(Container),
		Command: command,
		Environment: []types.KeyValuePair{
			{Name: aws.String("AGENTRELAY_CODE"), Value: aws.String(req.Code)},
			{Name: aws.String("AGENTRELAY_TIMEOUT"), Value: aws.String(strconv.Itoa(int(req.Timeout.Seconds())))},
		},
	}}}
}

// overridesSize is the length of the overrides as JSON, which is how ECS
// counts them.
func overridesSize(overrides *types.TaskOverride) int {
	type pair struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	}
	type container struct {
		Name        string   `json:"name"`
		Command     []string `json:"command"`
		Environment []pair   `json:"environment"`
	}
	var shape struct {
		ContainerOverrides []container `json:"containerOverrides"`
	}
	for _, over := range overrides.ContainerOverrides {
		item := container{Name: aws.ToString(over.Name), Command: over.Command}
		for _, env := range over.Environment {
			item.Environment = append(item.Environment, pair{aws.ToString(env.Name), aws.ToString(env.Value)})
		}
		shape.ContainerOverrides = append(shape.ContainerOverrides, item)
	}
	encoded, _ := json.Marshal(shape) // plain strings: cannot fail
	return len(encoded)
}

// wait polls until the task stops or ctx ends.
func (r *Runner) wait(ctx context.Context, taskARN string) (types.Task, error) {
	for attempt := 1; ; attempt++ {
		out, err := r.opts.ECS.DescribeTasks(ctx, &ecs.DescribeTasksInput{Cluster: &r.opts.Cluster, Tasks: []string{taskARN}})
		if err != nil {
			return types.Task{}, wrap(ctx, "describe task", err)
		}
		if len(out.Tasks) == 1 && aws.ToString(out.Tasks[0].LastStatus) == string(types.DesiredStatusStopped) {
			return out.Tasks[0], nil
		}
		if err := r.opts.Pause(ctx, attempt); err != nil {
			return types.Task{}, wrap(ctx, "wait for task", err)
		}
	}
}

// stop ends a task whose caller gave up. Best effort, on its own short
// deadline: the caller's ctx is already done.
func (r *Runner) stop(ctx context.Context, taskARN string) {
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_, _ = r.opts.ECS.StopTask(stopCtx, &ecs.StopTaskInput{
		Cluster: &r.opts.Cluster, Task: &taskARN, Reason: aws.String("agentrelay: caller gave up"),
	})
}

// result reads the task's log stream. The last lines may reach CloudWatch
// a moment after the task stops, so a stream without the rc line is read
// again a few times.
func (r *Runner) result(ctx context.Context, taskARN string, timeout time.Duration) (sandbox.Result, error) {
	stream := StreamPrefix + "/" + Container + "/" + taskARN[strings.LastIndex(taskARN, "/")+1:]
	const reads = 10
	for attempt := 1; ; attempt++ {
		lines, err := r.readStream(ctx, stream)
		if err != nil {
			return sandbox.Result{}, err
		}
		res, complete, err := parse(lines, timeout)
		if err != nil || complete {
			return res, err
		}
		if attempt == reads {
			return sandbox.Result{}, fmt.Errorf("%w: output of task %s never arrived in full", ErrUnavailable, taskARN)
		}
		if err := r.opts.Pause(ctx, attempt); err != nil {
			return sandbox.Result{}, wrap(ctx, "read output", err)
		}
	}
}

func (r *Runner) readStream(ctx context.Context, stream string) ([]string, error) {
	input := &cloudwatchlogs.GetLogEventsInput{
		LogGroupName: &r.opts.LogGroup, LogStreamName: &stream, StartFromHead: aws.Bool(true),
	}
	var lines []string
	for {
		out, err := r.opts.Logs.GetLogEvents(ctx, input)
		if err != nil {
			var missing interface{ ErrorCode() string }
			if errors.As(err, &missing) && missing.ErrorCode() == "ResourceNotFoundException" {
				return nil, nil // the stream is not there yet
			}
			return nil, wrap(ctx, "read output", err)
		}
		for _, event := range out.Events {
			lines = append(lines, aws.ToString(event.Message))
		}
		// The end: the forward token comes back unchanged.
		if out.NextForwardToken == nil || aws.ToString(out.NextForwardToken) == aws.ToString(input.NextToken) {
			return lines, nil
		}
		input.NextToken = out.NextForwardToken
	}
}

// parse rebuilds a Result from the wrapper's lines. complete is false
// until the rc line and every output line it counts have arrived.
func parse(lines []string, timeout time.Duration) (sandbox.Result, bool, error) {
	var out, errOut strings.Builder
	exitLine := ""
	for _, line := range lines {
		switch {
		case strings.HasPrefix(line, "out:"):
			out.WriteString(strings.TrimPrefix(line, "out:"))
		case strings.HasPrefix(line, "err:"):
			errOut.WriteString(strings.TrimPrefix(line, "err:"))
		case strings.HasPrefix(line, "agentrelay:rc:"):
			exitLine = strings.TrimPrefix(line, "agentrelay:rc:")
		}
	}
	if exitLine == "" {
		return sandbox.Result{}, false, nil
	}
	var numbers [4]int
	fields := strings.Split(strings.TrimSpace(exitLine), ":")
	for field := range numbers {
		var err error
		if len(fields) != len(numbers) {
			err = errors.New("want 4 fields")
		} else {
			numbers[field], err = strconv.Atoi(strings.TrimSpace(fields[field]))
		}
		if err != nil {
			return sandbox.Result{}, true, fmt.Errorf("%w: bad exit line %q", ErrUnavailable, exitLine)
		}
	}
	code, took, outBytes, errBytes := numbers[0], numbers[1], numbers[2], numbers[3]
	stdout, err := base64.StdEncoding.DecodeString(out.String())
	if err != nil {
		return sandbox.Result{}, true, fmt.Errorf("%w: stdout: %w", ErrUnavailable, err)
	}
	stderr, err := base64.StdEncoding.DecodeString(errOut.String())
	if err != nil {
		return sandbox.Result{}, true, fmt.Errorf("%w: stderr: %w", ErrUnavailable, err)
	}
	if len(stdout) != outBytes || len(stderr) != errBytes {
		return sandbox.Result{}, false, nil // a line is still on its way
	}
	res := sandbox.Result{ExitCode: code}
	res.Stdout, res.Truncated = capped(stdout)
	var cut bool
	res.Stderr, cut = capped(stderr)
	res.Truncated = res.Truncated || cut
	// 137 = killed by SIGKILL: by `timeout -s KILL` when the run lasted
	// the whole timeout (whole seconds, so within one), otherwise by the
	// memory limit or the code itself, and then it stays an exit code.
	if code == 137 && time.Duration(took+1)*time.Second >= timeout {
		res.ExitCode, res.TimedOut = -1, true
	}
	return res, true, nil
}

func capped(data []byte) (string, bool) {
	if len(data) > sandbox.MaxOutputBytes {
		return string(data[:sandbox.MaxOutputBytes]), true
	}
	return string(data), false
}

func pause(ctx context.Context, _ int) error {
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func wrap(ctx context.Context, action string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("ecs sandbox: %s: %w", action, errors.Join(ctxErr, err))
	}
	return fmt.Errorf("ecs sandbox: %s: %w", action, err)
}
