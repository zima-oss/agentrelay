package ecs

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	logtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	"github.com/aws/aws-sdk-go-v2/service/ecs/types"

	"github.com/zima-oss/agentrelay/internal/sandbox"
)

// fakeAWS plays ECS and CloudWatch Logs for one task at a time: the task
// is RUNNING for `running` polls, then STOPPED, and its log stream holds
// lines, served in pages of two, the last `late` lines only on a later
// read. The real wrapper on real images is checked in wrapper_docker_test.go,
// and the whole runner on Fargate in aws_test.go.
type fakeAWS struct {
	mu       sync.Mutex
	running  int
	exitCode *int32
	lines    []string
	late     int
	reads    int
	runs     []*ecs.RunTaskInput
	stopped  []string
	failures []types.Failure
}

const taskARN = "arn:aws:ecs:us-east-1:123456789012:task/agentrelay/abc123"

func (f *fakeAWS) RunTask(_ context.Context, in *ecs.RunTaskInput, _ ...func(*ecs.Options)) (*ecs.RunTaskOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs = append(f.runs, in)
	if f.failures != nil {
		return &ecs.RunTaskOutput{Failures: f.failures}, nil
	}
	return &ecs.RunTaskOutput{Tasks: []types.Task{{TaskArn: aws.String(taskARN)}}}, nil
}

func (f *fakeAWS) DescribeTasks(ctx context.Context, _ *ecs.DescribeTasksInput, _ ...func(*ecs.Options)) (*ecs.DescribeTasksOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.running > 0 {
		f.running--
		return &ecs.DescribeTasksOutput{Tasks: []types.Task{{LastStatus: aws.String("RUNNING")}}}, nil
	}
	return &ecs.DescribeTasksOutput{Tasks: []types.Task{{
		LastStatus: aws.String("STOPPED"), StoppedReason: aws.String("CannotPullContainerError"),
		Containers: []types.Container{{ExitCode: f.exitCode}},
	}}}, nil
}

func (f *fakeAWS) StopTask(_ context.Context, in *ecs.StopTaskInput, _ ...func(*ecs.Options)) (*ecs.StopTaskOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped = append(f.stopped, aws.ToString(in.Task))
	return &ecs.StopTaskOutput{}, nil
}

func (f *fakeAWS) GetLogEvents(_ context.Context, in *cloudwatchlogs.GetLogEventsInput, _ ...func(*cloudwatchlogs.Options)) (*cloudwatchlogs.GetLogEventsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if aws.ToString(in.LogStreamName) != "run/sandbox/abc123" || !aws.ToBool(in.StartFromHead) {
		return nil, errors.New("fake: unexpected stream " + aws.ToString(in.LogStreamName))
	}
	visible := f.lines
	if in.NextToken == nil {
		f.reads++
	}
	if f.reads == 1 {
		visible = f.lines[:len(f.lines)-f.late]
	}
	from := 0
	if in.NextToken != nil {
		from = len(aws.ToString(in.NextToken))
	}
	to := min(from+2, len(visible))
	var events []logtypes.OutputLogEvent
	for _, line := range visible[from:to] {
		events = append(events, logtypes.OutputLogEvent{Message: aws.String(line)})
	}
	// The token encodes the offset as its length; the end repeats it.
	return &cloudwatchlogs.GetLogEventsOutput{Events: events, NextForwardToken: aws.String(strings.Repeat("t", to))}, nil
}

// wrapped is what the wrapper prints for these streams and exit code.
func wrapped(stdout, stderr string, rc, took int) []string {
	var lines []string
	for _, stream := range []struct{ tag, data string }{{"out", stdout}, {"err", stderr}} {
		encoded := base64.StdEncoding.EncodeToString([]byte(stream.data[:min(len(stream.data), sandbox.MaxOutputBytes+1)]))
		for len(encoded) > 8000 {
			lines, encoded = append(lines, stream.tag+":"+encoded[:8000]), encoded[8000:]
		}
		if encoded != "" {
			lines = append(lines, stream.tag+":"+encoded)
		}
		lines = append(lines, "")
	}
	return append(lines, fmt.Sprintf("agentrelay:rc:%d:%d:%d:%d", rc, took, min(len(stdout), sandbox.MaxOutputBytes+1), min(len(stderr), sandbox.MaxOutputBytes+1)))
}

func newRunner(t *testing.T, fake *fakeAWS) *Runner {
	t.Helper()
	runner, err := New(Options{
		ECS: fake, Logs: fake, Cluster: "agentrelay", Subnets: []string{"subnet-1"}, SecurityGroup: "sg-1",
		LogGroup:        "/agentrelay/sandbox",
		TaskDefinitions: map[sandbox.Language]string{sandbox.Python: "agentrelay-python", sandbox.Node: "agentrelay-node"},
		Pause:           func(ctx context.Context, _ int) error { return ctx.Err() },
	})
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func exit(code int32) *int32 { return &code }

// A run: the task starts with the code in its environment, isolated in
// the network, and its output comes back apart, across log pages, with
// lines that arrive late.
func TestRun(t *testing.T) {
	stdout := strings.Repeat("hello\n", 3000) // more than one 8000-character line
	fake := &fakeAWS{running: 2, exitCode: exit(3), lines: wrapped(stdout, "bad\n", 3, 1), late: 2}
	res, err := newRunner(t, fake).Run(context.Background(), sandbox.Request{Language: sandbox.Node, Code: `console.log("hi")`})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stdout != stdout || res.Stderr != "bad\n" || res.ExitCode != 3 || res.TimedOut || res.Truncated {
		t.Errorf("result %+v", res)
	}
	in := fake.runs[0]
	net := in.NetworkConfiguration.AwsvpcConfiguration
	over := in.Overrides.ContainerOverrides[0]
	if aws.ToString(in.TaskDefinition) != "agentrelay-node" || in.LaunchType != types.LaunchTypeFargate ||
		net.AssignPublicIp != types.AssignPublicIpDisabled || net.SecurityGroups[0] != "sg-1" ||
		aws.ToString(over.Name) != Container || over.Command[0] != "sh" || over.Command[4] != "node" ||
		aws.ToString(over.Environment[0].Value) != `console.log("hi")` || aws.ToString(over.Environment[1].Value) != "10" {
		t.Errorf("RunTask %+v overrides %+v", in, over)
	}
}

func TestTimeoutAndTruncation(t *testing.T) {
	fake := &fakeAWS{exitCode: exit(137), lines: wrapped(strings.Repeat("x", sandbox.MaxOutputBytes+1), "", 137, 10)}
	res, err := newRunner(t, fake).Run(context.Background(), sandbox.Request{Language: sandbox.Python, Code: "while True: pass"})
	if err != nil || !res.TimedOut || res.ExitCode != -1 || !res.Truncated || len(res.Stdout) != sandbox.MaxOutputBytes {
		t.Fatalf("result %+v (stdout %d bytes), err %v", res, len(res.Stdout), err)
	}
}

// Code that does not fit ECS's overrides is refused before any task.
func TestCodeTooLong(t *testing.T) {
	fake := &fakeAWS{}
	_, err := newRunner(t, fake).Run(context.Background(), sandbox.Request{Language: sandbox.Python, Code: strings.Repeat("#", 8000)})
	if !errors.Is(err, sandbox.ErrBadRequest) || len(fake.runs) != 0 {
		t.Fatalf("err %v, %d tasks started", err, len(fake.runs))
	}
	// A JSON-escaped character counts as ECS counts it: 7000 newlines
	// are 14000 characters of overrides.
	_, err = newRunner(t, fake).Run(context.Background(), sandbox.Request{Language: sandbox.Python, Code: strings.Repeat("\n", 7000)})
	if !errors.Is(err, sandbox.ErrBadRequest) {
		t.Fatalf("escaped code accepted: %v", err)
	}
}

// Fargate's own failures are ErrUnavailable, not a result of the code.
func TestUnavailable(t *testing.T) {
	refused := &fakeAWS{failures: []types.Failure{{Reason: aws.String("RESOURCE:CPU")}}}
	if _, err := newRunner(t, refused).Run(context.Background(), sandbox.Request{Language: sandbox.Python, Code: "1"}); !errors.Is(err, ErrUnavailable) {
		t.Errorf("no capacity: %v", err)
	}
	noExit := &fakeAWS{} // stopped without an exit code: the image did not pull
	if _, err := newRunner(t, noExit).Run(context.Background(), sandbox.Request{Language: sandbox.Python, Code: "1"}); !errors.Is(err, ErrUnavailable) ||
		!strings.Contains(err.Error(), "CannotPullContainerError") {
		t.Errorf("no exit code: %v", err)
	}
	silent := &fakeAWS{exitCode: exit(0), lines: []string{"out:"}, late: 0}
	if _, err := newRunner(t, silent).Run(context.Background(), sandbox.Request{Language: sandbox.Python, Code: "1"}); !errors.Is(err, ErrUnavailable) {
		t.Errorf("output never complete: %v", err)
	}
}

// A caller that gives up stops the task: nothing keeps running (or billing).
func TestCancelStopsTheTask(t *testing.T) {
	fake := &fakeAWS{running: 1000}
	ctx, cancel := context.WithCancel(context.Background())
	runner := newRunner(t, fake)
	runner.opts.Pause = func(context.Context, int) error { cancel(); return context.Canceled }
	_, err := runner.Run(ctx, sandbox.Request{Language: sandbox.Python, Code: "1"})
	if !errors.Is(err, context.Canceled) || len(fake.stopped) != 1 || fake.stopped[0] != taskARN {
		t.Fatalf("err %v, stopped %v", err, fake.stopped)
	}
}

func TestBadOptions(t *testing.T) {
	if _, err := New(Options{}); err == nil {
		t.Error("empty options accepted")
	}
	fake := &fakeAWS{}
	if _, err := New(Options{ECS: fake, Logs: fake, Cluster: "c", Subnets: []string{"s"}, SecurityGroup: "g", LogGroup: "l",
		TaskDefinitions: map[sandbox.Language]string{sandbox.Python: "p"}}); err == nil {
		t.Error("a language without a task definition accepted")
	}
}

// SIGKILL before the timeout is the memory limit (or the code itself), not
// a timeout; and an output line that has not arrived yet is waited for,
// even when the exit line has.
func TestParse(t *testing.T) {
	res, complete, err := parse(wrapped("", "", 137, 2), 10*time.Second)
	if err != nil || !complete || res.TimedOut || res.ExitCode != 137 {
		t.Errorf("killed early: %+v complete %v err %v", res, complete, err)
	}
	stdout := strings.Repeat("y", 20000) // three out: lines
	lines := wrapped(stdout, "", 0, 0)
	missing := append(append([]string{}, lines[:1]...), lines[2:]...)
	if _, complete, err := parse(missing, 10*time.Second); complete || err != nil {
		t.Errorf("a missing middle line passed: complete %v err %v", complete, err)
	}
	if _, _, err := parse([]string{"agentrelay:rc:0"}, time.Second); !errors.Is(err, ErrUnavailable) {
		t.Errorf("old exit line: %v", err)
	}
}
