Fully interactive system design for the Prompt Processing System — complete with a live architecture diagram, annotated data flow, and all nine design sections.---

## 1. Architecture Design

### Component Breakdown

**API Gateway (FastAPI / Node.js + Express)**
The entry point for all client requests. Responsibilities: request validation, authentication (JWT/API keys), idempotency key extraction, and initial routing. It performs a semantic cache lookup *before* enqueueing — if a cache hit is found, the response is returned immediately without touching the queue. For cache misses, it generates a job ID, publishes to Kafka, and returns a `202 Accepted` with a polling URL or webhook callback endpoint.

**Message Queue (Apache Kafka)**
Kafka is the backbone of async durability. Prompts are published to a partitioned topic (`prompt-requests`). Partitioning by tenant ID or user ID ensures ordering within a user's session while allowing massive parallel throughput. Consumer groups allow horizontal worker scaling. Messages are durably persisted on disk — a worker crash doesn't lose work.

**Workers (Python / Node.js)**
Stateless consumer processes subscribed to the Kafka topic. Each worker: pulls a message, checks the semantic cache again (double-check pattern), acquires a rate-limit token, calls the LLM, writes the result to PostgreSQL and cache, then commits the Kafka offset. Offset is committed *only after* successful write — crash before commit = message redelivered automatically.

**Semantic Cache (Redis + Vector DB)**
Two-layer cache. First layer: exact-match hash lookup in Redis (< 1ms). Second layer: vector similarity search (e.g. pgvector or Qdrant) for semantically equivalent prompts. A similarity threshold (e.g. cosine similarity > 0.97) triggers a cache hit. Cache entries have a configurable TTL (e.g. 24h for factual prompts, shorter for dynamic ones).

**Rate Limiter (Redis + Token Bucket)**
A distributed token bucket stored in Redis, shared across all worker instances. Configured for 300 requests/min (5/sec), enforced at the worker level before any LLM call. Uses a Redis Lua script for atomic `GET`/`DECREMENT`/`SET` to avoid race conditions under concurrent workers.

**PostgreSQL**
Stores: job records (job ID, status, prompt hash, response, created/completed timestamps), audit logs, user quotas, and rate-limit override configs. Enables async polling, result retrieval, and downstream analytics.

---

## 2. Technology Choices

**Language: Python** — best-in-class LLM ecosystem (LangChain, tiktoken, sentence-transformers), async support via `asyncio`, and strong Kafka client libraries (`confluent-kafka-python`).

| Concern | Choice | Justification |
|---|---|---|
| Queue | Apache Kafka | Durable, replayable, high-throughput, partition-based parallelism |
| Cache | Redis + pgvector/Qdrant | Redis for sub-ms exact match; vector DB for semantic similarity |
| Storage | PostgreSQL | ACID guarantees for job state, audit trail |
| Embeddings | `sentence-transformers` (MiniLM) or OpenAI `text-embedding-3-small` | Fast, cheap embedding for semantic matching |
| Deployment | Docker + Kubernetes | Horizontal pod autoscaling for workers, rolling deployments |
| API framework | FastAPI (Python) | Async, auto-docs, Pydantic validation |
| Observability | Prometheus + Grafana + OpenTelemetry | Industry standard, integrates with Kubernetes |

Kafka over SQS/RabbitMQ because: SQS lacks replay, RabbitMQ lacks native partitioning at scale. Kafka's consumer groups make horizontal worker scaling trivial.

---

## 3. Data Flow (Step-by-Step)

```
Client → POST /prompt {prompt, idempotency_key}
  │
  ├─ [1] API Gateway validates auth, extracts idempotency_key
  │
  ├─ [2] Check PostgreSQL for idempotency_key → if exists, return cached job status
  │
  ├─ [3] Generate embedding for prompt → semantic cache lookup in Redis/Qdrant
  │       └─ Cache HIT  → return 200 with cached response immediately
  │       └─ Cache MISS → continue
  │
  ├─ [4] Publish message to Kafka topic `prompt-requests`
  │       payload: { job_id, prompt, embedding, idempotency_key, tenant_id, timestamp }
  │
  └─ [5] Return 202 Accepted { job_id, poll_url: /jobs/{job_id} }

Worker (Kafka Consumer):
  ├─ [6] Pull message from partition
  ├─ [7] Re-check semantic cache (second check — another worker may have just written it)
  ├─ [8] Acquire rate-limit token from Redis (block with backoff if exhausted)
  ├─ [9] Call LLM provider API with retry logic (exponential backoff, max 3 attempts)
  ├─ [10] Write response to PostgreSQL + Redis cache (with embedding)
  └─ [11] Commit Kafka offset → message acknowledged

Client polling:
  └─ GET /jobs/{job_id} → polls PostgreSQL for status (pending / completed / failed)
```

---

## 4. Rate Limiting Strategy

**Token Bucket in Redis (distributed, globally enforced)**

The bucket holds 300 tokens, refilled at 5 tokens/second. All workers share one bucket — no per-instance counters that could allow 300 × N requests from N workers. Implementation uses a Redis Lua script for atomicity:

```lua
-- Atomic token bucket check
local tokens = tonumber(redis.call('GET', KEYS[1])) or 300
local now = tonumber(ARGV[1])
local last = tonumber(redis.call('GET', KEYS[2])) or now
local refill = math.floor((now - last) * 5)   -- 5 tokens/sec
tokens = math.min(300, tokens + refill)
if tokens >= 1 then
  redis.call('SET', KEYS[1], tokens - 1)
  redis.call('SET', KEYS[2], now)
  return 1  -- allowed
else
  return 0  -- throttled
end
```

Workers that fail to acquire a token wait with exponential backoff (100ms, 200ms, 400ms...) before retrying. This creates natural back-pressure without dropping messages — they stay safely in Kafka. Provider-level 429 responses also decrement the bucket to self-calibrate.

---

## 5. Semantic Caching

**How it works**

Every prompt gets embedded into a high-dimensional vector (e.g. 384-dim via MiniLM). Before calling the LLM:

1. Compute SHA-256 hash of normalized prompt → check Redis for exact match (O(1), < 1ms)
2. On miss, query vector store with the embedding → find top-k neighbors within cosine similarity ≥ 0.97
3. On similarity hit, return the cached response with a `X-Cache: HIT-SEMANTIC` header

**Cache invalidation**

TTL-based: factual/static prompts get 24h TTL; dynamic prompts (anything with "today", "latest", user-specific context) get 1h or bypass cache entirely via a `no-cache` flag in the request. Manual invalidation via admin API for known-stale content.

**Trade-offs**

| Upside | Downside |
|---|---|
| 40–70% LLM call reduction on typical workloads | Embedding cost per request (~$0.00001 each) |
| Sub-millisecond response for cache hits | Similarity threshold tuning is application-specific |
| Reduces provider rate-limit pressure | Stale semantic hits if threshold is too loose |

---

## 6. Failure Handling

**Worker crashes:** Kafka offsets are committed *only after* successful job completion and DB write. A crashed worker leaves its offset uncommitted — Kafka rebalances the partition to another consumer, which reprocesses the message. No data loss.

**Message retries:** Workers retry LLM calls up to 3 times with exponential backoff (1s, 2s, 4s) for transient errors (5xx, timeouts). Provider-level 429s trigger a longer cooldown (30s) and backoff on the token bucket.

**Dead-letter queue:** After 3 failed attempts, the message is published to a `prompt-dlq` Kafka topic. A separate DLQ processor alerts on-call, logs the full trace, and stores the failed job in PostgreSQL with status `failed`. Dead messages can be replayed manually after root-cause resolution.

**Idempotency keys:** The `idempotency_key` (client-provided UUID) is stored in PostgreSQL on first receipt. Any duplicate request with the same key returns the original job result — no duplicate LLM calls, safe for client retries.

```
Failure matrix:
  LLM 5xx       → retry 3×, then DLQ
  LLM 429       → backoff 30s, retry, then DLQ
  Worker crash  → Kafka redelivers (uncommitted offset)
  DB write fail → worker retries write, does not commit offset
  Cache miss    → proceed to LLM (not a failure)
```

---

## 7. Scalability & Performance

**Horizontal worker scaling:** Workers are stateless Kubernetes pods. Kafka partition count defines the maximum parallelism (e.g. 30 partitions = max 30 workers). Use KEDA (Kubernetes Event-Driven Autoscaling) to scale worker pods based on Kafka consumer lag. At 300 req/min with average 2s LLM latency, ~10 workers handle steady state; autoscale to 30 during bursts.

**Load balancing:** The API Gateway layer sits behind a K8s `LoadBalancer` service or an NGINX ingress. Workers pull from Kafka (pull model) — no push-based load balancing needed.

**Throughput optimizations:**
- Batch embedding generation: compute embeddings for incoming request batches before cache lookup
- Redis pipelining: batch cache reads/writes in a single round-trip
- Keep-alive connections to LLM provider to reduce TCP overhead
- Async I/O throughout workers (`asyncio` + `aiohttp`) to eliminate blocking waits

---

## 8. Cost Optimization

**Semantic caching** is the highest-leverage cost lever — 40–70% LLM call reduction is realistic for typical enterprise workloads where users ask similar questions.

**Prompt compression:** Strip unnecessary whitespace, boilerplate system prompts from repeated calls. Use tiktoken to measure and enforce token budgets before sending.

**Model tiering:** Route simple/short prompts to cheaper models (e.g. GPT-3.5 / Haiku) and complex prompts to expensive ones (GPT-4 / Opus) based on a classification step. This alone can cut costs 50–80% on mixed workloads.

**Request batching:** For non-latency-sensitive tasks, batch multiple short prompts into a single LLM call (where provider APIs support it). OpenAI's Batch API offers 50% cost reduction with 24h turnaround for async workloads.

**Idle cache warming:** Pre-warm the cache with frequently asked questions during off-peak hours using historical query logs.

---

## 9. Reliability & Observability

**Logging (ELK Stack / Loki):** Structured JSON logs on every request: `{ job_id, tenant_id, prompt_hash, cache_hit, tokens_used, latency_ms, status, worker_id }`. Enables post-hoc debugging, cost attribution per tenant, and SLA tracking.

**Metrics (Prometheus + Grafana):** Key metrics to track:

- `prompt_queue_depth` — Kafka consumer lag, triggers autoscaling
- `llm_latency_p50/p95/p99` — SLA tracking
- `cache_hit_rate` — cost efficiency signal
- `rate_limit_tokens_remaining` — saturation warning
- `worker_error_rate` — failure health
- `dlq_message_count` — critical alert threshold

**Alerting (PagerDuty):** Alert on: DLQ depth > 10, LLM error rate > 5% over 5 min, Kafka lag > 1000 messages, p99 latency > 10s, rate limiter exhaustion lasting > 30s.

**Distributed tracing (OpenTelemetry + Jaeger):** Each request carries a `trace_id` propagated from API Gateway → Kafka header → Worker → LLM call. Enables full end-to-end latency breakdown across async boundaries — critical for diagnosing where the 2s became 10s.

---

## Suggested Changes to Your Original Design

| Area | Recommendation |
|---|---|
| Queue | Prefer **Kafka** over RabbitMQ/SQS for replay and partition-based scaling |
| Cache | Add a **two-tier cache** (Redis exact + vector similarity) instead of hash-only |
| Workers | Use **KEDA** for event-driven Kubernetes autoscaling tied to Kafka lag |
| Rate limiter | Move enforcement to **worker level** (not API gateway) — gateway is stateless, workers hold the token bucket |
| Embeddings | Use **MiniLM locally** for cache key generation to avoid a round-trip to a third-party embedding API on every request |
| Retries | Use **Kafka-native DLQ** (`prompt-dlq` topic) instead of application-level retry tables |
| Observability | Add **OpenTelemetry traces** with `trace_id` in Kafka message headers — critical for async debugging |
| Cost | Add **model routing** (cheap model for simple prompts) as a cost lever alongside caching |