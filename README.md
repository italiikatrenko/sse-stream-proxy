# sse-stream-proxy

A small HTTP proxy for server-sent event streams. It forwards an upstream SSE endpoint to local clients and keeps counters for streams, events, and event timing.

## Quick start

```sh
git clone https://github.com/italiikatrenko/sse-stream-proxy.git
cd sse-stream-proxy
go run . --listen :8080 --upstream http://localhost:9000
```

Point a client at the proxy:

```sh
curl -N http://localhost:8080/events
```

The proxy forwards the request path to the upstream base URL. `/stats` returns JSON counters and is not forwarded.

## Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--listen` | `:8080` | Address for the proxy listener. |
| `--upstream` | required | Upstream HTTP or HTTPS base URL. |

Exit codes:

| Code | Meaning |
| --- | --- |
| `0` | Clean shutdown. |
| `1` | Startup, flag, or listener error. |

## Sample

Upstream response:

```text
event: tick
data: {"value":1}

data: done
```

Client response through the proxy is unchanged. After the stream ends, `GET /stats` returns:

```json
{"streams":1,"active":0,"events":2,"total_event_ns":81234,"max_event_ns":53000,"upstream_errors":0}
```

Event timing starts at the first field of an event and ends at the blank separator line. A final unterminated event is counted when the upstream closes.

## Tests

```sh
go test ./...
```

Tests use `httptest` servers and do not require network access. The implementation uses only the Go standard library.
