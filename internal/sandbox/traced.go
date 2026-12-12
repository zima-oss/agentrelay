package sandbox

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Traced wraps a Runner so each run is a span "sandbox.run" with the
// language and the outcome. It is a decorator: the same interface in and
// out, so the docker adapter itself knows nothing about tracing.
func Traced(runner Runner, tracer trace.Tracer) Runner {
	return RunnerFunc(func(ctx context.Context, req Request) (Result, error) {
		ctx, span := tracer.Start(ctx, "sandbox.run", trace.WithAttributes(
			attribute.String("sandbox.language", string(req.Language)),
			attribute.Int("sandbox.code_bytes", len(req.Code)),
		))
		defer span.End()
		res, err := runner.Run(ctx, req)
		if err != nil {
			// The code did not run: a sandbox failure, shown red.
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return res, err
		}
		// A non-zero exit is the code's result, not a failed span.
		span.SetAttributes(
			attribute.Int("sandbox.exit_code", res.ExitCode),
			attribute.Bool("sandbox.timed_out", res.TimedOut),
			attribute.Bool("sandbox.truncated", res.Truncated),
		)
		return res, nil
	})
}
