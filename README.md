# fetcher_go

The fetch stage of the [Polyglot Pipeline](../README.md). It pulls web APIs and live
streams concurrently and stages the raw JSON as chunk files for the C++ encoder.
It uses only the Go standard library (no dependencies), including a hand-rolled WebSocket client.

```
fetcher -config fetcher.json [-once] [-v]
```

The Python orchestrator generates `fetcher.json` from the superproject's `pipeline.toml`,
so the two never drift apart. `-once` runs one round per source (streams for `once_duration`)
and exits.

## Sources

| kind | example | behavior |
|---|---|---|
| `gharchive` | GH Archive hours | follows the newest published hour, or a fixed `start`–`end` range. Resumes via `.done` markers |
| `jetstream` | Bluesky firehose (WebSocket) | resumes from `?cursor=time_us`, rewound 5 s. `max_replay` caps how far back a stale cursor may go |
| `sse` | Wikimedia EventStreams | resumes from `Last-Event-ID` |
| `poll` | USGS GeoJSON feeds | fixed `interval`, ETag / `If-None-Match` |

Request/response sources share a worker pool with per-source rate limits and retries with backoff.
Streams reconnect with backoff. A session that delivered events resets the backoff.

## Output

Chunks go to `<staging>/<source>/<fetched_at_ns>-<key>.jsonl[.gz]`, one envelope per line:
`{"src","key","fetched_at_ns","payload"}`. Each chunk is written to `*.tmp`, then renamed.
Stream chunks rotate every `rotate_every` (5 s) or `rotate_bytes` (8 MiB). The exact contract is
[`contracts/FORMAT.md`](../contracts/FORMAT.md) §1.

## Operations

* **Disk guard:** fetching pauses when free disk falls below `min_free_gb` or the data directory
  grows past `max_data_gb`. Streams disconnect and resume losslessly from their cursor.
* **Logs** are JSON lines on stderr. Lines with `"metrics": true` carry per-source counters,
  upstream lag, wire throughput (bytes counted at the TCP connection) and disk-guard state.
  The supervisor and dashboard read these.

## Develop

```sh
go vet ./... && go test -race ./...
go build -o bin/fetcher ./cmd/fetcher
```

MIT licensed. See [LICENSE](LICENSE).
