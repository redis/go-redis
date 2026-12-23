package redisotel

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.7.0"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/redis/go-redis/v9"
)

type providerFunc func(name string, opts ...trace.TracerOption) trace.TracerProvider

func (fn providerFunc) TracerProvider(name string, opts ...trace.TracerOption) trace.TracerProvider {
	return fn(name, opts...)
}

func TestNewWithTracerProvider(t *testing.T) {
	invoked := false

	tp := providerFunc(func(name string, opts ...trace.TracerOption) trace.TracerProvider {
		invoked = true
		return otel.GetTracerProvider()
	})

	_ = newTracingHook("redis-hook", WithTracerProvider(tp.TracerProvider("redis-test")))

	if !invoked {
		t.Fatalf("did not call custom TraceProvider")
	}
}

func TestWithDBStatement(t *testing.T) {
	provider := sdktrace.NewTracerProvider()
	hook := newTracingHook(
		"",
		WithTracerProvider(provider),
		WithDBStatement(false),
	)
	ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
	cmd := redis.NewCmd(ctx, "ping")
	defer span.End()

	processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
		attrs := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan).Attributes()
		for _, attr := range attrs {
			if attr.Key == semconv.DBStatementKey {
				t.Fatal("Attribute with db statement should not exist")
			}
		}
		return nil
	})
	err := processHook(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
}

func TestWithoutCaller(t *testing.T) {
	provider := sdktrace.NewTracerProvider()
	hook := newTracingHook(
		"",
		WithTracerProvider(provider),
		WithCallerEnabled(false),
	)
	ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
	cmd := redis.NewCmd(ctx, "ping")
	defer span.End()

	processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
		attrs := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan).Attributes()
		for _, attr := range attrs {
			switch attr.Key {
			case semconv.CodeFunctionKey,
				semconv.CodeFilepathKey,
				semconv.CodeLineNumberKey:
				t.Fatalf("Attribute with %s statement should not exist", attr.Key)
			}
		}
		return nil
	})
	err := processHook(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
}

func TestWithCommandFilterCtx(t *testing.T) {

	t.Run("filter out ping command", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithCommandFilterCtx(func(_ context.Context, cmd redis.Cmder) bool {
				return cmd.Name() == "ping"
			}),
		)
		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
		cmd := redis.NewCmd(ctx, "ping")
		defer span.End()

		processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() != "redis-test" || innerSpan.Name() == "ping" {
				t.Fatalf("ping command should not be traced")
			}

			return nil
		})
		err := processHook(ctx, cmd)
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("do not filter ping command", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithCommandFilterCtx(func(_ context.Context, cmd redis.Cmder) bool {
				return false // never filter
			}),
		)
		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
		cmd := redis.NewCmd(ctx, "ping")
		defer span.End()

		processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() != "ping" {
				t.Fatalf("ping command should be traced")
			}

			return nil
		})
		err := processHook(ctx, cmd)
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("auth command filtered with basic command filter", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithCommandFilterCtx(func(_ context.Context, cmd redis.Cmder) bool {
				return DefaultCommandFilter(cmd)
			}),
		)
		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
		cmd := redis.NewCmd(ctx, "auth", "test-password")
		defer span.End()

		processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() != "redis-test" || innerSpan.Name() == "auth" {
				t.Fatalf("auth command should not be traced by default")
			}

			return nil
		})
		err := processHook(ctx, cmd)
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("hello command filtered with basic command filter when sensitive", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithCommandFilterCtx(func(_ context.Context, cmd redis.Cmder) bool {
				return DefaultCommandFilter(cmd)
			}),
		)
		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
		cmd := redis.NewCmd(ctx, "hello", 3, "AUTH", "test-user", "test-password")
		defer span.End()

		processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() != "redis-test" || innerSpan.Name() == "hello" {
				t.Fatalf("auth command should not be traced by default")
			}

			return nil
		})
		err := processHook(ctx, cmd)
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("hello command not filtered with basic command filter when not sensitive", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithCommandFilterCtx(func(_ context.Context, cmd redis.Cmder) bool {
				return DefaultCommandFilter(cmd)
			}),
		)
		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
		cmd := redis.NewCmd(ctx, "hello", 3)
		defer span.End()

		processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() != "hello" {
				t.Fatalf("hello command should be traced")
			}

			return nil
		})
		err := processHook(ctx, cmd)
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("filter out command with custom context value", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithCommandFilterCtx(func(ctx context.Context, cmd redis.Cmder) bool {
				ctxValue := ctx.Value("filter")
				t.Log("filter context value:", ctxValue)
				return ctxValue == "true"
			}),
		)
		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
		ctx = context.WithValue(ctx, "filter", "true")
		cmd := redis.NewCmd(ctx, "ping")
		defer span.End()

		processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() != "redis-test" || innerSpan.Name() == "ping" {
				t.Fatalf("ping command should not be traced")
			}

			return nil
		})
		err := processHook(ctx, cmd)
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestWithCommandsFilterCtx(t *testing.T) {
	t.Run("filter out ping and info commands", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithCommandsFilterCtx(func(_ context.Context, cmds []redis.Cmder) bool {
				for _, cmd := range cmds {
					if cmd.Name() == "ping" || cmd.Name() == "info" {
						return true
					}
				}
				return false
			}),
		)

		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
		cmds := []redis.Cmder{
			redis.NewCmd(ctx, "ping"),
			redis.NewCmd(ctx, "info"),
		}
		defer span.End()

		processPipelineHook := hook.ProcessPipelineHook(func(ctx context.Context, cmds []redis.Cmder) error {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() != "redis-test" || innerSpan.Name() == "redis.pipeline ping\ninfo" {
				t.Fatalf("ping and info commands should not be traced")
			}
			return nil
		})
		err := processPipelineHook(ctx, cmds)
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("do not filter ping and info commands", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithCommandsFilterCtx(func(_ context.Context, cmds []redis.Cmder) bool {
				return false // never filter
			}),
		)
		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
		cmds := []redis.Cmder{
			redis.NewCmd(ctx, "ping"),
			redis.NewCmd(ctx, "info"),
		}
		defer span.End()
		processPipelineHook := hook.ProcessPipelineHook(func(ctx context.Context, cmds []redis.Cmder) error {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() != "redis.pipeline ping info" {
				t.Fatalf("ping and info commands should be traced")
			}

			return nil
		})

		err := processPipelineHook(ctx, cmds)
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("filter out commands with custom context value", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithCommandsFilterCtx(func(ctx context.Context, cmds []redis.Cmder) bool {
				ctxValue := ctx.Value("filter")
				t.Log("filter context value:", ctxValue)
				return ctxValue == "true"
			}),
		)
		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")

		ctx = context.WithValue(ctx, "filter", "true")

		cmds := []redis.Cmder{
			redis.NewCmd(ctx, "ping"),
			redis.NewCmd(ctx, "info"),
		}
		defer span.End()

		processPipelineHook := hook.ProcessPipelineHook(func(ctx context.Context, cmds []redis.Cmder) error {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() != "redis-test" || innerSpan.Name() == "redis.pipeline ping\ninfo" {
				t.Fatalf("ping and info commands should not be traced")
			}
			return nil
		})
		err := processPipelineHook(ctx, cmds)
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestWithDialFilterCtx(t *testing.T) {
	t.Run("filter out dial", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithDialFilterCtx(func(_ context.Context, network, addr string) bool {
				return true
			}),
		)
		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
		defer span.End()
		dialHook := hook.DialHook(func(ctx context.Context, network, addr string) (conn net.Conn, err error) {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() == "redis.dial" {
				t.Fatalf("dial should not be traced")
			}
			return nil, nil
		})

		_, err := dialHook(ctx, "tcp", "localhost:6379")
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("do not filter dial", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithDialFilterCtx(func(_ context.Context, network, addr string) bool {
				return false // never filter
			}),
		)
		ctx, span := provider.Tracer("redis-test").Start(context.TODO(), "redis-test")
		defer span.End()
		dialHook := hook.DialHook(func(ctx context.Context, network, addr string) (conn net.Conn, err error) {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() != "redis.dial" {
				t.Fatalf("dial should be traced")
			}
			return nil, nil
		})
		_, err := dialHook(ctx, "tcp", "localhost:6379")
		if err != nil {
			t.Fatal(err)
		}
	})

	t.Run("filter out dial with custom context value", func(t *testing.T) {
		provider := sdktrace.NewTracerProvider()
		hook := newTracingHook(
			"",
			WithTracerProvider(provider),
			WithDialFilterCtx(func(ctx context.Context, _, _ string) bool {
				ctxValue := ctx.Value("filter")
				return ctxValue == "true"
			}),
		)
		ctx := context.TODO()
		ctx = context.WithValue(ctx, "filter", "true")
		ctx, span := provider.Tracer("redis-test").Start(ctx, "redis-test")
		defer span.End()
		dialHook := hook.DialHook(func(ctx context.Context, network, addr string) (conn net.Conn, err error) {
			innerSpan := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan)
			if innerSpan.Name() == "redis.dial" {
				t.Fatalf("dial should not be traced")
			}
			return nil, nil
		})

		_, err := dialHook(ctx, "tcp", "localhost:6379")
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestTracingHook_DialHook(t *testing.T) {
	imsb := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(imsb))
	hook := newTracingHook(
		"redis://localhost:6379",
		WithTracerProvider(provider),
	)

	tests := []struct {
		name    string
		errTest error
	}{
		{"nil error", nil},
		{"test error", fmt.Errorf("test error")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer imsb.Reset()

			dialHook := hook.DialHook(func(ctx context.Context, network, addr string) (conn net.Conn, err error) {
				return nil, tt.errTest
			})
			if _, err := dialHook(context.Background(), "tcp", "localhost:6379"); err != tt.errTest {
				t.Fatal(err)
			}

			assertEqual(t, 1, len(imsb.GetSpans()))

			spanData := imsb.GetSpans()[0]
			assertEqual(t, instrumName, spanData.InstrumentationLibrary.Name)
			assertEqual(t, "redis.dial", spanData.Name)
			assertEqual(t, trace.SpanKindClient, spanData.SpanKind)
			assertAttributeContains(t, spanData.Attributes, semconv.DBSystemRedis)
			assertAttributeContains(t, spanData.Attributes, semconv.DBConnectionStringKey.String("redis://localhost:6379"))

			if tt.errTest == nil {
				assertEqual(t, 0, len(spanData.Events))
				assertEqual(t, codes.Unset, spanData.Status.Code)
				assertEqual(t, "", spanData.Status.Description)
				return
			}

			assertEqual(t, 1, len(spanData.Events))
			assertAttributeContains(t, spanData.Events[0].Attributes, semconv.ExceptionTypeKey.String("*errors.errorString"))
			assertAttributeContains(t, spanData.Events[0].Attributes, semconv.ExceptionMessageKey.String(tt.errTest.Error()))
			assertEqual(t, codes.Error, spanData.Status.Code)
			assertEqual(t, tt.errTest.Error(), spanData.Status.Description)
		})
	}
}

func TestTracingHook_ProcessHook(t *testing.T) {
	imsb := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(imsb))
	hook := newTracingHook(
		"redis://localhost:6379",
		WithTracerProvider(provider),
	)

	tests := []struct {
		name    string
		errTest error
	}{
		{"nil error", nil},
		{"test error", fmt.Errorf("test error")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer imsb.Reset()

			cmd := redis.NewCmd(context.Background(), "ping")
			processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
				return tt.errTest
			})
			assertEqual(t, tt.errTest, processHook(context.Background(), cmd))
			assertEqual(t, 1, len(imsb.GetSpans()))

			spanData := imsb.GetSpans()[0]
			assertEqual(t, instrumName, spanData.InstrumentationLibrary.Name)
			assertEqual(t, "ping", spanData.Name)
			assertEqual(t, trace.SpanKindClient, spanData.SpanKind)
			assertAttributeContains(t, spanData.Attributes, semconv.DBSystemRedis)
			assertAttributeContains(t, spanData.Attributes, semconv.DBConnectionStringKey.String("redis://localhost:6379"))
			assertAttributeContains(t, spanData.Attributes, semconv.DBStatementKey.String("ping"))

			if tt.errTest == nil {
				assertEqual(t, 0, len(spanData.Events))
				assertEqual(t, codes.Unset, spanData.Status.Code)
				assertEqual(t, "", spanData.Status.Description)
				return
			}

			assertEqual(t, 1, len(spanData.Events))
			assertAttributeContains(t, spanData.Events[0].Attributes, semconv.ExceptionTypeKey.String("*errors.errorString"))
			assertAttributeContains(t, spanData.Events[0].Attributes, semconv.ExceptionMessageKey.String(tt.errTest.Error()))
			assertEqual(t, codes.Error, spanData.Status.Code)
			assertEqual(t, tt.errTest.Error(), spanData.Status.Description)
		})
	}
}

func TestTracingHook_ProcessPipelineHook(t *testing.T) {
	imsb := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(imsb))
	hook := newTracingHook(
		"redis://localhost:6379",
		WithTracerProvider(provider),
	)

	tests := []struct {
		name    string
		errTest error
	}{
		{"nil error", nil},
		{"test error", fmt.Errorf("test error")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer imsb.Reset()

			cmds := []redis.Cmder{
				redis.NewCmd(context.Background(), "ping"),
				redis.NewCmd(context.Background(), "ping"),
			}
			processHook := hook.ProcessPipelineHook(func(ctx context.Context, cmds []redis.Cmder) error {
				return tt.errTest
			})
			assertEqual(t, tt.errTest, processHook(context.Background(), cmds))
			assertEqual(t, 1, len(imsb.GetSpans()))

			spanData := imsb.GetSpans()[0]
			assertEqual(t, instrumName, spanData.InstrumentationLibrary.Name)
			assertEqual(t, "redis.pipeline ping", spanData.Name)
			assertEqual(t, trace.SpanKindClient, spanData.SpanKind)
			assertAttributeContains(t, spanData.Attributes, semconv.DBSystemRedis)
			assertAttributeContains(t, spanData.Attributes, semconv.DBConnectionStringKey.String("redis://localhost:6379"))
			assertAttributeContains(t, spanData.Attributes, semconv.DBStatementKey.String("ping\nping"))

			if tt.errTest == nil {
				assertEqual(t, 0, len(spanData.Events))
				assertEqual(t, codes.Unset, spanData.Status.Code)
				assertEqual(t, "", spanData.Status.Description)
				return
			}

			assertEqual(t, 1, len(spanData.Events))
			assertAttributeContains(t, spanData.Events[0].Attributes, semconv.ExceptionTypeKey.String("*errors.errorString"))
			assertAttributeContains(t, spanData.Events[0].Attributes, semconv.ExceptionMessageKey.String(tt.errTest.Error()))
			assertEqual(t, codes.Error, spanData.Status.Code)
			assertEqual(t, tt.errTest.Error(), spanData.Status.Description)
		})
	}
}

func TestTracingHook_ProcessHook_LongCommand(t *testing.T) {
	imsb := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(imsb))
	hook := newTracingHook(
		"redis://localhost:6379",
		WithTracerProvider(provider),
	)
	longValue := strings.Repeat("a", 102400)

	tests := []struct {
		name     string
		cmd      redis.Cmder
		expected string
	}{
		{
			name:     "short command",
			cmd:      redis.NewCmd(context.Background(), "SET", "key", "value"),
			expected: "SET key value",
		},
		{
			name:     "set command with long key",
			cmd:      redis.NewCmd(context.Background(), "SET", longValue, "value"),
			expected: "SET " + longValue + " value",
		},
		{
			name:     "set command with long value",
			cmd:      redis.NewCmd(context.Background(), "SET", "key", longValue),
			expected: "SET key " + longValue,
		},
		{
			name:     "set command with long key and value",
			cmd:      redis.NewCmd(context.Background(), "SET", longValue, longValue),
			expected: "SET " + longValue + " " + longValue,
		},
		{
			name:     "short command with many arguments",
			cmd:      redis.NewCmd(context.Background(), "MSET", "key1", "value1", "key2", "value2", "key3", "value3", "key4", "value4", "key5", "value5"),
			expected: "MSET key1 value1 key2 value2 key3 value3 key4 value4 key5 value5",
		},
		{
			name:     "long command",
			cmd:      redis.NewCmd(context.Background(), longValue, "key", "value"),
			expected: longValue + " key value",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer imsb.Reset()

			processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
				return nil
			})

			if err := processHook(context.Background(), tt.cmd); err != nil {
				t.Fatal(err)
			}

			assertEqual(t, 1, len(imsb.GetSpans()))

			spanData := imsb.GetSpans()[0]

			var dbStatement string
			for _, attr := range spanData.Attributes {
				if attr.Key == semconv.DBStatementKey {
					dbStatement = attr.Value.AsString()
					break
				}
			}

			if dbStatement != tt.expected {
				t.Errorf("Expected DB statement: %q\nGot: %q", tt.expected, dbStatement)
			}
		})
	}
}

func TestTracingHook_ProcessPipelineHook_LongCommands(t *testing.T) {
	imsb := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(imsb))
	hook := newTracingHook(
		"redis://localhost:6379",
		WithTracerProvider(provider),
	)

	tests := []struct {
		name     string
		cmds     []redis.Cmder
		expected string
	}{
		{
			name: "multiple short commands",
			cmds: []redis.Cmder{
				redis.NewCmd(context.Background(), "SET", "key1", "value1"),
				redis.NewCmd(context.Background(), "SET", "key2", "value2"),
			},
			expected: "SET key1 value1\nSET key2 value2",
		},
		{
			name: "multiple short commands with long key",
			cmds: []redis.Cmder{
				redis.NewCmd(context.Background(), "SET", strings.Repeat("a", 102400), "value1"),
				redis.NewCmd(context.Background(), "SET", strings.Repeat("b", 102400), "value2"),
			},
			expected: "SET " + strings.Repeat("a", 102400) + " value1\nSET " + strings.Repeat("b", 102400) + " value2",
		},
		{
			name: "multiple short commands with long value",
			cmds: []redis.Cmder{
				redis.NewCmd(context.Background(), "SET", "key1", strings.Repeat("a", 102400)),
				redis.NewCmd(context.Background(), "SET", "key2", strings.Repeat("b", 102400)),
			},
			expected: "SET key1 " + strings.Repeat("a", 102400) + "\nSET key2 " + strings.Repeat("b", 102400),
		},
		{
			name: "multiple short commands with long key and value",
			cmds: []redis.Cmder{
				redis.NewCmd(context.Background(), "SET", strings.Repeat("a", 102400), strings.Repeat("b", 102400)),
				redis.NewCmd(context.Background(), "SET", strings.Repeat("c", 102400), strings.Repeat("d", 102400)),
			},
			expected: "SET " + strings.Repeat("a", 102400) + " " + strings.Repeat("b", 102400) + "\nSET " + strings.Repeat("c", 102400) + " " + strings.Repeat("d", 102400),
		},
		{
			name: "multiple long commands",
			cmds: []redis.Cmder{
				redis.NewCmd(context.Background(), strings.Repeat("a", 102400), "key1", "value1"),
				redis.NewCmd(context.Background(), strings.Repeat("a", 102400), "key2", "value2"),
			},
			expected: strings.Repeat("a", 102400) + " key1 value1\n" + strings.Repeat("a", 102400) + " key2 value2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer imsb.Reset()

			processHook := hook.ProcessPipelineHook(func(ctx context.Context, cmds []redis.Cmder) error {
				return nil
			})

			if err := processHook(context.Background(), tt.cmds); err != nil {
				t.Fatal(err)
			}

			assertEqual(t, 1, len(imsb.GetSpans()))

			spanData := imsb.GetSpans()[0]

			var dbStatement string
			for _, attr := range spanData.Attributes {
				if attr.Key == semconv.DBStatementKey {
					dbStatement = attr.Value.AsString()
					break
				}
			}

			if dbStatement != tt.expected {
				t.Errorf("Expected DB statement:\n%q\nGot:\n%q", tt.expected, dbStatement)
			}
		})
	}
}

// newTestRing returns a Ring with one shard that fails to dial, so commands
// still run through the shard's hooks without a Redis server.
func newTestRing(addr string) *redis.Ring {
	return redis.NewRing(&redis.RingOptions{
		Addrs:              map[string]string{"shard": addr},
		HeartbeatFrequency: time.Hour,
		MaxRetries:         -1,
		DialerRetries:      1,
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("no server")
		},
	})
}

func TestInstrumentTracingRing(t *testing.T) {
	imsb := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(imsb))

	rdb := newTestRing("127.0.0.1:6379")
	defer rdb.Close()
	if err := InstrumentTracing(rdb, WithTracerProvider(provider)); err != nil {
		t.Fatal(err)
	}

	for _, port := range []int{
		6379, // the shard created by NewRing
		6380, // a shard added later
	} {
		rdb.SetAddrs(map[string]string{"shard": fmt.Sprintf("127.0.0.1:%d", port)})
		imsb.Reset()

		_ = rdb.Get(context.Background(), "key").Err()

		var spans []tracetest.SpanStub
		for _, span := range imsb.GetSpans() {
			if span.Name == "get" {
				spans = append(spans, span)
			}
		}
		assertEqual(t, 1, len(spans))
		assertAttributeContains(t, spans[0].Attributes, attribute.Int("server.port", port))
	}
}

// startAttrsSampler records the attributes every span is started with. Unlike
// an exported span, they are not deduplicated by the SDK.
type startAttrsSampler struct {
	mu    sync.Mutex
	attrs [][]attribute.KeyValue
}

func (s *startAttrsSampler) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	s.mu.Lock()
	s.attrs = append(s.attrs, slices.Clone(p.Attributes))
	s.mu.Unlock()
	return sdktrace.SamplingResult{Decision: sdktrace.RecordAndSample}
}

func (s *startAttrsSampler) Description() string { return "startAttrsSampler" }

func TestInstrumentTracingClusterNodeAttributes(t *testing.T) {
	sampler := &startAttrsSampler{}
	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sampler))

	rdb := redis.NewClusterClient(&redis.ClusterOptions{
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{
				{Start: 0, End: 8191, Nodes: []redis.ClusterNode{{Addr: "10.0.0.1:7000"}}},
				{Start: 8192, End: 16383, Nodes: []redis.ClusterNode{{Addr: "10.0.0.2:7000"}}},
			}, nil
		},
		MaxRedirects:  -1,
		DialerRetries: 1,
		Dialer: func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("no server")
		},
	})
	defer rdb.Close()
	if err := InstrumentTracing(rdb, WithTracerProvider(provider)); err != nil {
		t.Fatal(err)
	}

	// "b" hashes to slot 3300 and "a" to slot 15495: one key per node.
	_ = rdb.Get(context.Background(), "b").Err()
	_ = rdb.Get(context.Background(), "a").Err()

	sampler.mu.Lock()
	defer sampler.mu.Unlock()

	hosts := map[string]bool{}
	for _, attrs := range sampler.attrs {
		var addrs int
		for _, a := range attrs {
			if a.Key == "server.address" {
				addrs++
				hosts[a.Value.AsString()] = true
			}
		}
		if addrs != 1 {
			t.Fatalf("span started with %d server.address attributes, want 1: %v", addrs, attrs)
		}
	}
	assertEqual(t, 2, len(hosts))
}

func assertEqual(t *testing.T, expected, actual interface{}) {
	t.Helper()
	if expected != actual {
		t.Fatalf("expected %v, got %v", expected, actual)
	}
}

func assertAttributeContains(t *testing.T, attrs []attribute.KeyValue, attr attribute.KeyValue) {
	t.Helper()
	for _, a := range attrs {
		if a == attr {
			return
		}
	}
	t.Fatalf("attribute %v not found", attr)
}

// A hook further down the chain may wrap redis.Nil; a missing key is still
// not a failure of the command.
func TestWrappedNilIsNotAnError(t *testing.T) {
	wrapped := fmt.Errorf("get key: %w", redis.Nil)

	imsb := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(imsb))
	hook := newTracingHook("", WithTracerProvider(provider))

	cmd := redis.NewCmd(context.Background(), "get", "key")
	processHook := hook.ProcessHook(func(ctx context.Context, cmd redis.Cmder) error {
		return wrapped
	})
	assertEqual(t, wrapped, processHook(context.Background(), cmd))
	assertEqual(t, 1, len(imsb.GetSpans()))

	spanData := imsb.GetSpans()[0]
	assertEqual(t, 0, len(spanData.Events))
	assertEqual(t, codes.Unset, spanData.Status.Code)

	assertEqual(t, attribute.String("status", "nil"), statusAttr(wrapped))
}
