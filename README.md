# Log Intelligence Platform

Semantic log search over Wikimedia events, Mastodon posts, and webhook logs — streaming ingestion, content-based embedding reuse, and hybrid dense+sparse search.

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

```bash
docker-compose up --build
```

| Service    | URL                        |
|------------|----------------------------|
| Dashboard  | http://localhost:3000      |
| API        | http://localhost:8000      |
| Qdrant UI  | http://localhost:6333/dashboard |
| Redis      | localhost:6379             |

Wait ~2 minutes for models to download and events to accumulate, then open the dashboard and search.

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

## Benchmark

With the stack running and at least a few thousand events ingested:

```bash
pip install -r requirements-benchmark.txt
python benchmark.py
```

The benchmark currently assumes a single `logs` collection and needs updating for time-partitioned indexing and isolated run counters. Its output should not yet be used to establish end-to-end throughput, cache hit ratios, or latency targets.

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

All settings live in `.env.example`. Copy to `.env` to override defaults:

```bash
cp .env.example .env
```

Key variables: `REDIS_URL`, `QDRANT_URL`, `BATCH_SIZE`, `EMBED_BATCH_SIZE`, `RRF_K`.

## UI

Open http://localhost:3000 for the search dashboard — dark terminal theme, live stats bar, severity filters, and query-term highlighting.
