# Log Intelligence Platform

Ingest logs from Wikimedia, Mastodon, or your own applications, then search them
by meaning and keywords. The dashboard combines hybrid search, event details,
surrounding logs, live processing stats, and retry/dead-letter management.

- Filter searches by time, source, and severity, including DEBUG.
- Expand a result to inspect its original JSON and nearby events.
- Inspect failed deliveries and replay dead letters after fixing the cause.
- Recover interrupted processing with durable counters and pending-message recovery.
- Bound stored history with configurable retention, and isolate malformed events
  without stopping valid logs.

## Architecture

```
                    ┌─────────────────────────────────────────────────────────┐
                    │                  Wikimedia EventStreams                   │
                    │         https://stream.wikimedia.org/.../recentchange     │
                    └──────────────────────────┬──────────────────────────────┘
                                               │ SSE (~50 evt/s)
                                               ▼
┌──────────────┐   XADD    ┌──────────────┐  XREADGROUP  ┌──────────────┐
│   Ingester   │──────────▶│    Redis     │─────────────▶│  Processor   │
│  (aiohttp)   │ logs:raw  │   Streams    │  batch=50    │ dedup+embed  │
└──────────────┘           └──────┬───────┘              └──────┬───────┘
                                  │                               │
                                  │ stats                         │ upsert
                                  ▼                               ▼
                           ┌──────────────┐              ┌──────────────┐
                           │   FastAPI    │◀── search ──│    Qdrant    │
                           │   Query API  │              │ dense+BM42   │
                           └──────┬───────┘              └──────────────┘
                                  │
                                  ▼
                           ┌──────────────┐
                           │   Frontend   │
                           │  (nginx:3000)│
                           └──────────────┘
```

## Quickstart

Requires Docker with Compose v2.24 or newer.

```bash
cp .env.example .env
# Optional: edit .env to choose sources, ports, and retention settings.
docker compose up --build -d
docker compose logs -f processor  # Ctrl-C stops log output, not the services.
```

| Service    | URL                        |
|------------|----------------------------|
| Dashboard  | http://localhost:3000      |
| API        | http://localhost:8000      |
| Qdrant UI  | http://localhost:6333/dashboard |
| Redis      | localhost:6379             |

The first startup downloads embedding models and may take a few minutes. Open
http://localhost:3000 once the services are ready. Interactive API documentation
is available at http://localhost:8000/docs.

By default, Wikimedia and Mastodon supply sample traffic alongside the webhook.
To use only your own logs, set `LOG_SOURCES=webhook` in `.env` and restart with
`docker compose up -d`. Send a log as shown below, then search for its message.

Stop the stack with `docker compose down`; its named volumes preserve stored data.

### Example search

```bash
curl -X POST http://localhost:8000/search \
  -H "Content-Type: application/json" \
  -d '{"query":"bot edited science article","time_window_hours":2,"severity":["INFO","WARN"],"limit":10}'
```

## How It Works

### Hybrid Search

Every log line is indexed twice in Qdrant:

1. **Dense vector** (384-dim, `all-MiniLM-L6-v2`) — captures semantic meaning. A query like *"vandalism reverted"* matches *"undo destructive edit"* even without shared keywords.
2. **Sparse vector** (BM42) — captures keyword relevance. Exact terms like usernames or page titles rank highly.

At query time both searches run in parallel across the selected time partitions. Each channel's candidates are merged, deduplicated by event ID, and sorted globally by relevance before **Reciprocal Rank Fusion (RRF)**:

```
score = 1/(60 + dense_rank) + 1/(60 + sparse_rank)
```

This avoids normalizing incompatible score scales and consistently surfaces results strong in either channel.

### Embedding Reuse and Template Grouping

Each full message is embedded to preserve its meaning. Identical messages reuse a cached dense vector identified by a versioned SHA-256 key containing the embedding model and message. Sparse vectors are generated from the full message.

Separately, structural templates are hashed for grouping:

```
"Alice edited Python (programming language): +42 bytes"
  →  "<user> edited <page>: <delta> bytes"
```

Template hashes do not identify dense vectors: unrelated errors or page edits must not share an embedding merely because their structure matches. The reported deduplication ratio counts dense cache hits from prior batches; within-batch reuse also avoids repeated encoding but is not included in that counter. No fixed cache hit ratio is guaranteed.

Existing points indexed with template embeddings retain their old vectors. After upgrading, replay retained events through the processor or rebuild into a fresh `QDRANT_COLLECTION_PREFIX`. New cache keys bypass the old template cache; this does not automatically reindex historical points.

### Reliable Ingestion and Recovery

`POST http://localhost:8081/ingest` accepts a JSON object with a required `message` and optional `service`, `severity`, and `timestamp`:

```bash
curl -i http://localhost:8081/ingest \
  -H 'Content-Type: application/json' \
  -d '{"message":"payment gateway timed out","service":"checkout","severity":"ERROR"}'
```

The response is `202` only after Redis acknowledges the stream append. A full backlog or exhausted HTTP write slots returns `429`; write failures or timeouts return `503`. Both retryable responses include `Retry-After: 1`. There is no in-memory acceptance queue. `WEBHOOK_MAX_INFLIGHT` bounds concurrent writes and `WEBHOOK_WRITE_TIMEOUT_SEC` bounds their duration.

`STREAM_MAX_LEN` is a hard admission limit (minimum 2). At capacity, an atomic operation trims only entries older than every consumer group's pending/unread boundary. It refuses new events when no safe space exists, including when no group has begun consuming. Feed adapters retain the current event and retry instead of dropping it. A slow or abandoned consumer group intentionally prevents unsafe trimming; remove abandoned groups only after deciding their backlog is no longer needed.

Processors reclaim stale pending entries on both raw and retry streams with `XAUTOCLAIM`. Set `PENDING_IDLE_MS` above the longest expected batch duration (default five minutes); shorter values can cause concurrent redelivery. Each process generates a unique consumer name unless `CONSUMER_NAME` is set explicitly. Use distinct names for replicas.

Retry/DLQ transfer checks ownership and appends to the destination before acknowledging the source in one Redis operation. Future retries remain pending until due, and fresh logs receive processing time on every iteration. Delivery is at least once: a crash after indexing can replay a point, whose stable ID makes the Qdrant upsert idempotent. A timed-out HTTP write may also have reached Redis; reuse the original explicit timestamp, service, and message when retrying the same request. This is not a general idempotency-key API.

Redis persistence determines host-crash durability. Compose enables AOF with Redis's default fsync policy; an HTTP success is a Redis acknowledgment, not a promise that data has already been fsynced. Automatic retention bounds stored history as described below; backups remain separate.

## Benchmark

With the stack running:

```bash
pip install -r requirements-benchmark.txt
python benchmark.py
```

The benchmark works with hourly/day partitions and falls back to synthetic logs
when the stream is empty. Each run receives unique point IDs and current UTC
timestamps. Completion requires finding every generated ID in Qdrant; a timeout
fails the command. No live counters are reset. JSON output distinguishes stream
admission rate, verified end-to-end indexing rate, and HTTP search percentiles.
Search latency measures the configured shared index, not an isolated database.

Use `--count 500 --rate 200 --queries 20 --timeout 120` to choose a workload.
`--cleanup` removes only the run's verified points after measuring. Failed runs
keep diagnostic data, and the default keeps successful run data as well. Cache
hits are reported only when scoped run counters are available.

## Processing Metrics

Completion counters are durable Redis increments committed with each owned
stream acknowledgment. Restarts and multiple workers do not overwrite totals;
repeating an acknowledgment does not count it twice. They count successful
deliveries (including explicit replays), not distinct Qdrant point IDs. Benchmark
run counters expire after 24 hours. Health distinguishes retained stream history
from pending/undelivered backlog and reports ingestion rate for the last complete
minute. `METRICS_PREFIX` must match across services and the benchmark.

## Retention

Retention runs every five minutes under a Redis lease. Defaults keep log
partitions and dead letters for 30 days, acknowledged raw history for 24 hours,
completed retry history for seven days, embedding vectors for 24 hours, and
minute/embedding timing samples for two hours. Pending and unread stream entries
are never removed by history cleanup. Replay markers are deleted atomically with
their expired dead-letter entries and are otherwise retained.

Review these settings before starting with existing data. Use
the following command to preview expired partitions without deleting anything:

```bash
docker compose exec processor python -m processor.maintenance --dry-run
```

`RETENTION_ENABLED=false` disables
automatic sweeps; vector keys still have individual TTLs. Only strictly named,
wholly expired time partitions are dropped, and the legacy collection is cleaned
by its timestamp filter. Existing unbounded cache hashes receive a migration TTL.

## Input Validation and Failure Isolation

Search inputs are bounded: query text is 1–4096 characters, time windows are
positive and at most 168 hours, result limits are 1–100, and source/severity
lists must contain valid nonblank values. DEBUG is supported in the dashboard.
Partition fan-out is bounded by `SEARCH_PARTITION_CONCURRENCY` (default 8).
All accepted timestamps normalize to UTC; invalid, non-finite, and unsupported
timestamp values are rejected. Event IDs, raw JSON objects, and field lengths
are validated consistently. Wikimedia IDs use upstream IDs scoped by wiki,
and byte deletions retain their negative sign.

The processor validates each delivery before embedding. Invalid schema or retry
metadata is quarantined individually with its error and original stream ID;
valid neighbors continue. Record-specific encoding/payload errors are bisected
until the offending record is isolated. Infrastructure failures retain the
normal retry/backoff path. Failed acknowledgments leave indexed work pending for
recovery. Feed adapters reject permanently invalid records without trapping the
source in an infinite write-retry loop; `/stats` exposes rejection counts.

## Regression Checks

Python retrieval tests run without services or model downloads:

```bash
python3 -m unittest discover -s tests -v
```

Dashboard DOM tests verify literal rendering of untrusted log fields and safe highlighting (Node.js 22.22.2+, 24.15+, or 26+):

```bash
cd frontend
npm ci
npm test
```

Processor regressions exercise `process_batch` with deterministic model and database doubles using the real runtime libraries:

```bash
docker build -f processor/Dockerfile -t log-processor:test .
docker run --rm -v "$PWD/integration:/app/integration:ro" --entrypoint python \
  log-processor:test -m unittest discover -s integration -v
```

Real-Redis recovery tests run when `REDIS_TEST_URL` is set. GitHub CI provisions a Redis 7 service and runs these tests as well as the model-free processor regressions. To run them against an isolated local service from Docker Desktop, add `-e REDIS_TEST_URL=redis://host.docker.internal:6379/0` to the processor test command. Tests use randomly named keys and require a non-production Redis instance.

HTTP ingestion regressions run in the ingester image:

```bash
docker build -f ingester/Dockerfile -t log-ingester:test .
docker run --rm -v "$PWD/ingester_tests:/app/ingester_tests:ro" --entrypoint python \
  log-ingester:test -m unittest discover -s ingester_tests -v
```

## Project Structure

```
├── docker-compose.yml
├── .env.example
├── benchmark.py
├── ingester/          # SSE → Redis Streams
├── processor/         # dedup, embed, Qdrant index
├── api/               # FastAPI hybrid search
└── frontend/          # single-file dashboard
```

## Configuration

Docker Compose v2.24+ loads `.env.example` defaults followed by an optional
`.env`. Explicit service overrides are no longer hard-coded over those values.
Copy the example and edit `.env` to override defaults:

```bash
cp .env.example .env
```

Common settings:

- `LOG_SOURCES`: comma-separated `wikimedia`, `mastodon`, and/or `webhook`.
- `API_PORT`, `WEBHOOK_PORT`, `FRONTEND_PORT`: service access ports.
- `BATCH_SIZE`, `EMBED_BATCH_SIZE`: processing and embedding batch sizes.
- `LOG_RETENTION_HOURS`, `DLQ_HISTORY_HOURS`: indexed log and dead-letter retention.
- `REDIS_URL`, `QDRANT_URL`: backing services; the example uses Compose service names.
- `RRF_K`: dense/keyword rank fusion tuning.

See [.env.example](.env.example) for defaults and additional settings.

The shared settings model validates URL schemes, distinct stream/replay keys,
partition granularity, field lengths, and timeouts. Error messages redact input
values. Invalid source selections fail startup rather than silently disabling a
source. Connection timeouts are finite and configurable.

`API_PORT`, `WEBHOOK_PORT`, and `FRONTEND_PORT` change the relevant host/container
ports; the nginx template follows `API_PORT` automatically. `REDIS_PORT` and
`QDRANT_PORT` change host access ports while internal service ports stay fixed.
The frontend receives only its API port, not ingestion credentials. `.env` and
local dependency directories are excluded from Docker build contexts.

## UI

Open http://localhost:3000 for the search dashboard — dark terminal theme, live stats bar, severity filters, and query-term highlighting.

### Event details and surrounding logs

Expand any search result to inspect its event ID, partition, metadata, and original JSON. The processor retains raw payloads for newly indexed events; older points remain readable but show an explanation when raw JSON is unavailable. Re-ingest an older event to populate its raw payload.

Details show up to ten events before and ten after the selected timestamp, from the same service and source within five minutes, ordered chronologically across time partitions. The selected event is highlighted. Timestamp indexes are created lazily on the relevant collections, so the first expansion can take longer.

The API exposes `GET /events/{point_uuid}?collection=logs_...`. Optional `context_limit` (1–50 per side) and `window_seconds` (1–3600 per side) control context. `/search` returns the point `id` and `collection` needed for this call. Raw payloads are fetched on expansion rather than included in every search result.

### Retry and dead-letter management

The **Delivery queues** panel shows failure reasons, retry counts, scheduled retry times, stored payloads, and paginated history. The retry view distinguishes undelivered, pending, and completed deliveries; completed stream history is not presented as active work. Retries execute automatically.

In the dead-letter view, select up to 50 failed entries and click **Replay selected** after resolving the underlying processing issue. The API validates stored events, resets retry counts, and atomically enqueues them into the raw stream while recording a replay marker. Concurrent or repeated requests for the same DLQ entry return the existing replay result instead of creating another delivery. Original event IDs and timestamps are preserved; historical events will still fall outside a recent search window.

DLQ entries remain visible as replay history. A replay that fails processing can create a new DLQ entry with its own retry history. Malformed stored events cannot be replayed until their underlying data issue is resolved. Older failures may lack failure-reason metadata.

API endpoints:

- `GET /queues/retry` and `GET /queues/dlq`: newest-first history with optional `limit` (1–100) and exclusive `cursor`; continue using the returned `next_cursor`.
- `POST /queues/dlq/replay` with `{"ids":["1234567890-0"]}`: per-entry results (`replayed`, `already_replayed`, `full`, `invalid`, or `not_found`). Partial failures do not block valid entries. A `full` result leaves the entry available for replay later.

`DLQ_REPLAY_KEY` configures the Redis replay-marker hash. Preserve markers alongside retained DLQ history to retain duplicate-replay protection. These operator endpoints share the existing local dashboard's access model; authentication and tenant isolation remain separate roadmap work.

API regressions use Qdrant's local query engine plus an isolated Redis service:

```bash
docker build -f api/Dockerfile -t log-api:test .
docker run --rm -e REDIS_TEST_URL=redis://host.docker.internal:6379/0 \
  -v "$PWD/api_tests:/app/api_tests:ro" --entrypoint python \
  log-api:test -m unittest discover -s api_tests -v
```
