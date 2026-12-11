# Local long-session benchmark

This measures the current Temporal engine and PostgreSQL session adapter, not
model quality or production capacity. It uses a scripted model, synthetic tool
results, and disposable loopback services. No cloud or paid services are used.

## Run it

From the workspace root, with Python 3, a trusted Temporal CLI, PostgreSQL
binaries, and the locked Cargo dependencies already available offline:

```sh
python3 docs/benchmarks/run-long-sessions.py \
  --temporal /absolute/path/to/temporal \
  --postgres-bin "$(pg_config --bindir)"
```

The runner initializes a fresh PostgreSQL cluster and a local Temporal dev
server, assigns separate loopback ports, and shuts both down on exit. The Rust
probe rejects non-loopback endpoints and requires a disposable-cluster marker.
The command prints the retained logs directory. Run it a second time with
`--incremental` to compare the opt-in per-turn PostgreSQL layout. Each run uses a
separate fresh cluster. Avoid concurrent builds when comparing latency; run
`cargo clean` once local validation is complete.

## Workload and measurements

- **Default (`Off`) vs. `Adaptive`:** One session at a time, 240 sequential turns
  each, and one 96 KiB tool result every 30 turns. Adaptive uses an 8,192-token
  input budget and a scripted compactor. Continue-As-New is set to ten turns to
  keep the benchmark bounded. There are no streamed text deltas.
- **Worker restart:** Shut down and re-create the worker halfway through. Resume
  against the same database and retry the last request ID. The test checks that
  the retry does not execute the model or tool again and that all eight tool
  results survive byte-for-byte. Concatenating the history pages must also
  reproduce the exact stored transcript.
- **Payload edge:** Separate sessions return a 2 MiB raw tool result using
  the legacy path, the new default, and the new Adaptive path. The legacy
  path must report the Temporal payload failure; the new paths must retain
  the exact result and forward it to the model. A fourth case writes a 9 MiB
  result, retrieves it from full history, and checks the explicit oversized
  entry error on history paging. The tool runs once and a following turn still
  works in each case.

Timing windows use the 20 turns ending at turn 20, 120, and 240. PostgreSQL
write timings cover the adapter's `FinishResponse` mutation and receipt,
including the row lock, validation, writes, and commit. Full-history and
first-page timings are the medians of seven reads each, excluding measurement
serialization. The largest returned page counts compact JSON entry bodies,
not SQL protocol overhead or bytes read from disk. WAL is the delta for the whole isolated PostgreSQL cluster, not a
per-query counter. Temporal history sizes are reported by the server across the
entire Continue-As-New chain. The largest payload is the `data` field, not
protobuf or transport overhead. End-to-end turn timing includes resolving an
older session handle through its rollover chain; it isn't a database timer.

## Temporal payload results

Local macOS arm64, PostgreSQL 16.14, Temporal CLI 1.10.1 (Server 1.32.2).
Both sessions completed all 240 turns and passed the restart, deduplication,
and exact tool-result checks.

| Temporal metric | Off, before → after | Adaptive, before → after |
|---|---:|---:|
| Total history | 437.9 → 1.83 MiB | 3.5 → 2.00 MiB |
| Runs | 83 → 25 | 25 → 25 |
| Largest accepted payload | 901.2 KiB → 529 B | 96.4 KiB → 668 B |

Before, the largest `Off` payload was the full record returned by a storage
Activity, and the largest Adaptive payload was a tool result sent to a storage
Activity. After, both maxima were Continue-As-New inputs. These are measured
sizes for this workload, not a general payload ceiling. Other messages such as
model responses and streamed previews can still hit
[Temporal deployment limits](https://docs.temporal.io/self-hosted-guide/defaults)
(default 512 KiB warning, 2 MiB limit).

The 2 MiB tool passed byte-for-byte with both new paths. The legacy path still
reported `[TMPRL1103]` as uncertain. After removing the separate SDK result
cap, the per-turn PostgreSQL test also preserved the 9 MiB raw result with
no Temporal payload larger than 663 bytes. In every case the tool ran once.
These edge cases do not contribute to the measured sessions' WAL or timings.

## PostgreSQL layout comparison

Both layouts use the same reference-only Temporal workflow and the same 240-turn
workloads. Each per-turn write serializes the affected turn and a bounded head,
not all preceding turns. Pages use indexed positions and sizes rather than
returning the whole transcript. Legacy rows still support the API, but load
the whole document first.

| Metric | Off, document → per-turn | Adaptive, document → per-turn |
|---|---:|---:|
| Final-response commit p50 at turn 20 | 2.0 → 2.1 ms | 1.9 → 2.4 ms |
| Final-response commit p50 at turn 240 | 43.4 → 5.1 ms | 46.8 → 4.9 ms |
| PostgreSQL WAL per session | 495 → 12.6 MiB | 536 → 14.6 MiB |
| First history page p50 at turn 240 | 9.8 → 3.2 ms | 11.6 → 3.7 ms |
| Largest page body | 108 KiB (equal) | 112 KiB (equal) |

Both layouts kept the largest accepted Temporal payload at 529 B for Off and
668 B for Adaptive, with 25 runs per session. Full transcript and paged
history matched exactly, and the 2 MiB tool results still survived without a
second execution. The typical synthetic end-to-end turn remained about 300 ms;
the database improvements do not imply the same speedup across the system.

The [per-turn layout](../../crates/rusty-bot-postgres/README.md) remains opt-in
for new sessions. Full exports still grow with the transcript, and `Off`
still reads the full successful model prefix. This is a local single-session
measurement, not a concurrency, retention, or production sizing guarantee.
