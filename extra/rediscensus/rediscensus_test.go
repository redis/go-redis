package rediscensus

import (
	"context"
	"fmt"
	"testing"

	"go.opencensus.io/trace"

	"github.com/redis/go-redis/v9"
)

type spanRecorder struct {
	spans []*trace.SpanData
}

func (r *spanRecorder) ExportSpan(s *trace.SpanData) {
	r.spans = append(r.spans, s)
}

func TestProcessHookWrappedNilIsNotAnError(t *testing.T) {
	rec := &spanRecorder{}
	trace.RegisterExporter(rec)
	defer trace.UnregisterExporter(rec)
	trace.ApplyConfig(trace.Config{DefaultSampler: trace.AlwaysSample()})

	// A hook that runs after the tracing hook is allowed to wrap the error.
	wrapped := fmt.Errorf("get: %w", redis.Nil)

	tests := []struct {
		name      string
		err       error
		wantError bool
	}{
		{"bare nil reply", redis.Nil, false},
		{"wrapped nil reply", wrapped, false},
		{"other error", fmt.Errorf("boom"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec.spans = nil

			hook := NewTracingHook().ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
				cmd.SetErr(tt.err)
				return tt.err
			})
			cmd := redis.NewStringCmd(context.Background(), "get", "missing")
			_ = hook(context.Background(), cmd)

			if len(rec.spans) != 1 {
				t.Fatalf("got %d spans, want 1", len(rec.spans))
			}
			_, gotError := rec.spans[0].Attributes["error"]
			if gotError != tt.wantError {
				t.Errorf("span error attribute set = %v, want %v", gotError, tt.wantError)
			}
			if got := len(rec.spans[0].Annotations) > 0; got != tt.wantError {
				t.Errorf("span has error annotation = %v, want %v", got, tt.wantError)
			}
		})
	}
}
