# OpenTelemetry instrumentation for go-redis

## Installation

```bash
go get github.com/redis/go-redis/extra/redisotel/v9
```

## Usage

Tracing is enabled by adding a hook:

```go
import (
    "github.com/redis/go-redis/v9"
    "github.com/redis/go-redis/extra/redisotel/v9"
)

rdb := redis.NewClient(&redis.Options{...})

// Enable tracing instrumentation.
if err := redisotel.InstrumentTracing(rdb); err != nil {
	panic(err)
}

// Enable metrics instrumentation.
if err := redisotel.InstrumentMetrics(rdb); err != nil {
	panic(err)
}
```

See [example](../../example/otel) and
[Monitoring Go Redis Performance and Errors](https://redis.uptrace.dev/guide/go-redis-monitoring.html)
for details.

## Custom attributes

Use `WithAttributesFunc` to attach dynamic attributes to traces and metrics
based on the request `context.Context` and the executed Redis command(s). It is
called only in `ProcessHook` (with the single command) and `ProcessPipelineHook`
(with all commands in the pipeline), not in `DialHook`. Built-in and static
attributes take precedence if a returned attribute uses the same key.

```go
customAttrFn := func(ctx context.Context, cmds []redis.Cmder) []attribute.KeyValue {
	var attrs []attribute.KeyValue

	if method, ok := ctx.Value(myMethodKey).(string); ok {
		attrs = append(attrs, attribute.String("rpc.method", method))
	}

	return attrs
}

if err := redisotel.InstrumentTracing(rdb, redisotel.WithAttributesFunc(customAttrFn)); err != nil {
	panic(err)
}
if err := redisotel.InstrumentMetrics(rdb, redisotel.WithAttributesFunc(customAttrFn)); err != nil {
	panic(err)
}
```

## Connection pool usage

`db.client.connections.usage` reports open connections with `state="idle"` or
`state="used"`. Pool snapshots exclude pending `MinIdleConns` dials. If a snapshot
contains more idle than total connections, the metrics callback reports an error
through `otel.Handle` and omits both usage states for that collection rather than
reporting a wrapped or negative count. The callback still succeeds so other
metrics can be exported.
