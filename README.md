# Game Leaderboard: gRPC service with a REST/JSON baseline

A leaderboard service in Java 21 / Spring Boot 4 that exposes the same business logic twice: as a **gRPC service over HTTP/2 with Protobuf** and as a **REST/JSON API over HTTP/1.1** used as the measurement baseline. PostgreSQL is the source of truth and runs the **tuned schema** from the DB tuning work (secondary indexes for every API query, monthly partitions of the match log, one active season enforced by the database). Redis is **only a cache**: a ZSET per leaderboard for rank / top-N / neighbours, and a Spring Cache (`@Cacheable` + TTL) for `GET top` pages. When Redis is cold or down, every read is answered by the indexed Postgres queries. Matches can also be submitted **asynchronously through Kafka**: the API publishes the match and returns `202`, and a consumer writes it to Postgres and Redis. Writes are **idempotent** by match id, every hop has a **timeout**, and the client **retries** only transient failures. Every dependency call (Postgres, Kafka, Redis) is wrapped in **Resilience4j: timeout + retry + circuit breaker, with a fallback**.

## 1. Architecture

```mermaid
flowchart LR
  C[Client] --> GW[API Gateway / Load Balancer]
  GW -->|gRPC :9090, HTTP/2| SVC[Leaderboard service<br/>Spring Boot]
  GW -.->|REST :8080, HTTP/1.1, baseline| SVC
  SVC -->|source of truth| PG[(PostgreSQL 16<br/>players, seasons, leaderboards,<br/>leaderboard_entries,<br/>match_results partitioned by month)]
  SVC -->|cache| RD[(Redis<br/>ZSET per board,<br/>top pages with TTL)]
  RD -. cold / down: fall back .-> PG
  SVC -->|async submit: publish, 202| K[[Kafka<br/>match-results]]
  K -->|consumer group| W[MatchConsumer<br/>same SubmitMatch logic]
  W --> PG
  W --> RD
  W -. cannot be applied .-> DLT[[match-results-dlt]]
```

Both the gRPC service and the REST controller are thin adapters over one `LeaderboardCore`, so any measured difference comes from the protocol and serialization, not from business logic.

### Schema (Flyway `V1__schema.sql`)

```
players             (id bigint identity PK, username UNIQUE, region char(2), created_at)
seasons             (id PK, starts_at, ends_at, is_active)   + UNIQUE INDEX ((true)) WHERE is_active
leaderboards        (id PK, season_id FK, game_mode, UNIQUE(season_id, game_mode))
leaderboard_entries (leaderboard_id FK, player_id FK, score, wins, losses, best_score, updated_at,
                     PK(leaderboard_id, player_id))
                     + INDEX (leaderboard_id, score DESC, player_id DESC)      -- top, rank, neighbours
match_results       (match_id, player_id, leaderboard_id, score_delta, is_win, placement, duration_ms,
                     finished_at, PK(match_id, player_id, finished_at))
                     PARTITION BY RANGE (finished_at): monthly + DEFAULT
                     + INDEX (player_id, finished_at DESC)                     -- match history
```

`ensure_match_partitions(from, to)` creates missing monthly partitions (UTC month boundaries) and moves rows that already landed in DEFAULT. The migration creates the current month + 3; `PartitionMaintenance` keeps that window moving (on startup and daily). The original tuning scripts (`before` / `after` schemas, used for EXPLAIN and pgbench) are kept in `db/tuning/` and are not Flyway migrations.

| API | Postgres query (fallback / source) | Redis |
| --- | --- | --- |
| `GetTop` | `ORDER BY score DESC, player_id DESC LIMIT/OFFSET` (index scan) | `@Cacheable` page (TTL 5 s) over `ZREVRANGE` |
| `GetPlayerRank` | PK lookup + `1 + count(*) WHERE (score, player_id) > (s, p)` | `ZREVRANK` (stats always from the PK lookup) |
| `GetNeighbors` | two index ranges `(score, player_id) > / < (s, p)` | `ZREVRANK` + `ZREVRANGE` |
| `GetMatchHistory` | `WHERE player_id = ? ORDER BY finished_at DESC` (per-partition index) | — |
| `SubmitMatch` | insert into `match_results` + upsert `leaderboard_entries` | versioned `ZADD` after commit |

## 2. Why gRPC

| Topic | Decision | Why |
| --- | --- | --- |
| Service protocol | gRPC over HTTP/2 + Protobuf | Binary payloads, multiplexed connections, built-in deadlines, retries, server streaming |
| Real-time table updates | gRPC server streaming (`WatchTop`) | Same contract and tooling; WebSocket is only needed at the browser edge |
| Baseline | REST/JSON on Spring MVC calling the same core logic | Isolates the protocol cost from business logic |
| Ranking | Redis ZSET as a cache over the indexed Postgres queries | O(log N) rank (a B-tree count is O(rank)); Postgres keeps serving if Redis is gone |
| Source of truth | PostgreSQL, tuned schema | Profiles, entries, match log, partitions |

## 3. API contract

The contract is [`src/main/proto/leaderboard/v2/leaderboard.proto`](src/main/proto/leaderboard/v2/leaderboard.proto). v2 replaced v1 because the model changed: a write is a finished match (one result per player), and ids are numbers (players `bigint`, leaderboards `int`) instead of UUIDs.

| gRPC (`leaderboard.v2.LeaderboardService`) | REST baseline |
| --- | --- |
| `SubmitMatch` | `POST /v2/leaderboards/{id}/matches` |
| `SubmitMatchAsync` (via Kafka) | `POST /v2/leaderboards/{id}/matches/async` → `202` |
| none (poll for an async match) | `GET /v2/matches/{matchId}` → `200` applied / `404` not (yet) |
| `GetTop` | `GET /v2/leaderboards/{id}/top?limit&offset` |
| `GetNeighbors` | `GET /v2/leaderboards/{id}/players/{pid}/neighbors?radius` |
| `GetPlayerRank` | `GET /v2/leaderboards/{id}/players/{pid}` |
| `GetMatchHistory` | `GET /v2/players/{pid}/matches?limit&beforeMs` |
| `WatchTop` (server streaming) | none: REST would need WebSocket or SSE |

Scoring: a player's first match on a board starts from 1000; each result adds `score_delta`, the score never goes below 0, `best_score` keeps the maximum, `wins` / `losses` count results. Equal scores are ordered by player id, higher first, in both Postgres and Redis.

| Cause | gRPC status | HTTP | Client retries? |
| --- | --- | --- | --- |
| Bad UUID, missing field, duplicate player in a match, `finished_at` in the future, unknown player | `INVALID_ARGUMENT` | 400 | no |
| Unknown leaderboard, player not ranked | `NOT_FOUND` | 404 | no |
| Match id reused with a different payload | `ALREADY_EXISTS` | 409 | no |
| Leaderboard of an inactive season | `FAILED_PRECONDITION` | 422 | no |
| Pool exhausted, statement timeout, Postgres down | `UNAVAILABLE` | 503 | **yes** |
| Circuit breaker open or TimeLimiter timeout, and no fallback applies | `UNAVAILABLE` | 503 | **yes** |
| Write while Postgres **and** Kafka are unavailable | `UNAVAILABLE` | 503 | **yes** |

With one of them down, a write still succeeds through the other: the sync submit answers `202 {"status":"queued"}` (gRPC `queued = true`), the async submit `200 {"status":"applied"}` (gRPC `applied = true`). A read answered from the fallback has the header `X-Data-Stale: true`.

Redis failures never reach the caller.

## 4. Idempotency, cache consistency, timeouts and retries

**Idempotency.** The game server generates the `match_id` (UUID) and sends the same request on every attempt (`client/LeaderboardClient`, `client/RestLeaderboardClient`). In `LeaderboardCore.submitMatch`, in one transaction:

1. `pg_advisory_xact_lock(match_id)` serializes concurrent attempts of one match.
2. The match is looked up by `match_id` alone. `finished_at` is part of the partitioned table's primary key, so a retry with another timestamp would not conflict on insert; the lookup catches it. Same payload: the current scores are returned with `replayed = true`. Different payload: `ALREADY_EXISTS` / 409.
3. Otherwise the results go into `match_results`, and each player's entry is upserted in `player_id` order, so two matches that share players cannot deadlock.

**Ranking cache (ZSET).** Keys per board share a hash tag: `lb:{id}:z` (member = player id zero-padded to 19 digits, so equal scores sort like `player_id DESC`), `lb:{id}:v` (version = wins + losses, +1 per match), `lb:{id}:ready` (TTL 6 h).
- After the commit, a Lua script applies each new score only if its version is newer, so out-of-order updates and replays cannot roll a score back.
- On startup and every 30 s, `RankingCacheLoader` rebuilds every board of the active season that is not loaded. It copies the board page by page by primary key into staging keys while live writes go to both copies, then renames them in one script. Other boards are rebuilt on their first read.
- If the update after a commit fails (Redis down or slow), the write still succeeds and the board is marked stale. It is invalidated as soon as Redis answers again, so reads go to Postgres until the next rebuild. The `ready` TTL bounds any drift that could remain (for example, a crash between commit and cache update).
- Every Redis command goes through the `redis` circuit breaker: after a few failures the cache is skipped without waiting for a timeout per request, and trial calls close it again when Redis answers.

**Top pages (`@Cacheable` + TTL).** `TopCache.top` is cache-aside through Spring Cache on Redis (`config/CacheConfig`). The key is `top::<lb>:<limit>:<offset>`, the value is the page as JSON, and the TTL is `leaderboard.cache.top-ttl` (5 s). A miss computes the page (ZSET or Postgres) and stores it; concurrent misses on one instance compute it once (`sync = true`). Pages are not evicted on writes, so a page is at most one TTL old. `WatchTop` bypasses this cache and pushes fresh snapshots. The Redis operations of this cache also go through the `redis` circuit breaker (`config/CircuitBreakerCache`): a failure or an open breaker is a miss, and the page is computed uncached.

**Async write path (Kafka).** `POST .../matches/async` and `SubmitMatchAsync` take the same body and run the same checks that need no write (payload rules, the leaderboard exists and is open). A request that fails them gets its 4xx at once and is not published. Otherwise the match is published to the topic `match-results` (3 partitions, key = match id, JSON `kafka/MatchEvent`), and the API answers `202` only after the broker acknowledges it (`acks=all`, idempotent producer), so an accepted match is durable. `MatchConsumer` (group `leaderboard-score-writer`, one thread per partition) calls the same `LeaderboardCore.submitMatch` as the sync API: one Postgres transaction, then the Redis ZSET.
- **At-least-once delivery, exactly-once effect.** A redelivered record or a client retry is a replay of the match id, so it does not change the score again. Offsets are committed after the record is applied.
- **Errors** (`kafka/KafkaConfig`):
  - Postgres unavailable: retried with backoff (0.5 s, doubling to 10 s) without limit. The partition waits, nothing is skipped, and the consumer catches up when the database is back.
  - A record that can never be applied (unreadable JSON, unknown player, a payload conflict, a season closed after it was accepted): moved to `match-results-dlt` at once, so it does not block the records behind it.
  - Anything else: 3 retries, then the dead-letter topic.
- **Kafka down:** the publish fails within about 1–3 s (`max.block.ms`, `delivery.timeout.ms`), and the match is written to Postgres directly (see Resilience4j below). Only when Postgres is down too does the API answer `503`; the client retries with the same match id.
- **Retention:** 24 h and 128 MB per partition (dead letters: 7 days, 64 MB). The topic is a hand-off queue; Postgres keeps the history.

**Resilience4j** (`resilience/`). `ResilientLeaderboard` sits between the API adapters (REST, gRPC, `TopCache`) and `LeaderboardCore`. `Resilience` composes the decorators in the order of the Resilience4j aspects, `Retry(CircuitBreaker(TimeLimiter(call)))`. The numbers are in `application.properties` (`resilience4j.*`, through `resilience4j-spring-boot4`); the predicates are in `ResilienceConfig` / `Failures`. Only infrastructure failures count against a breaker, are retried or trigger a fallback. A client mistake (400/404/409/422) is answered as it is and never opens a breaker.

| Dependency | Timeout | Retry | Circuit breaker | Fallback |
| --- | --- | --- | --- | --- |
| Postgres, reads | TimeLimiter 800 ms | 2 attempts, fast failures only | `db-read`: last 20 calls, opens at 50 % failures or 80 % slow (> 800 ms), open 5 s | last successful answer for the same request (up to 10 min old), `X-Data-Stale: true`; none known: 503 |
| Postgres, writes | TimeLimiter 1.5 s | 2 attempts, fast failures only | `db-write`, same rules, slow > 1.5 s | queue the match in Kafka: `202 queued`, the consumer applies it when Postgres is back |
| Kafka, publish | TimeLimiter 4 s (above the producer's own 3 s) | 2 attempts, retriable broker errors only | `kafka`: last 10 calls, open 10 s | write to Postgres directly: `200 applied` |
| Redis (ZSET and `@Cacheable`) | Lettuce command timeout 200 ms | none: the fallback is cheaper than a second try | `redis`: last 10 calls, open 2 s | read from Postgres; a cache miss |

- **Why the TimeLimiter.** `statement_timeout` is enforced by the Postgres server, so a frozen server (or a lost network path) holds the call until the 30 s socket timeout. The TimeLimiter answers the caller after 800 ms / 1.5 s instead. The call runs on a worker thread and ends by itself later. The workers are platform threads: calls nest (a read may load the leaderboard status inside Caffeine's `synchronized` cache load), and on JDK 21 a virtual thread blocked there pins its carrier. In a 1-CPU pod that hung every database call.
- **Why no retry after a timeout.** That attempt has already used the time budget, and a second one would only double the wait. Retries are for fast failures (no pooled connection, connection refused, deadlock), where one more try is cheap.
- **Fallbacks never chain.** Sync write: Postgres → Kafka. Async write: Kafka → Postgres. With both down the answer is 503. Both write paths are safe together because a match is applied once by match id, whichever copy reaches Postgres first.
- **Leaderboard status** (exists / accepts matches, `core/LeaderboardCatalog`), which both write paths check first: refreshed in the background 30 s after it was loaded, and the old status is kept while the reload fails, for up to 1 h. So the write fallbacks keep working through a long Postgres outage. A status not in the cache is loaded through `db-read` (at most 800 ms, then 503).
- **Not wrapped:** the Kafka consumer calls `LeaderboardCore` directly. It has its own unlimited backoff and must not fall back to Kafka.
- **Observability:** each state change is logged (`circuit breaker db-read: CLOSED_TO_OPEN`). Breaker states show in `GET /actuator/health` (`circuitBreakers`), counters in `/actuator/metrics/resilience4j.circuitbreaker.calls`, `/actuator/metrics/leaderboard.fallbacks`.

**Timeouts.** Each inner timeout is smaller than the deadline of the caller above it. gRPC propagates the client's deadline, and the service checks it (`grpc/Deadlines`) before doing work for a caller that has already given up.

| Hop | Timeout |
| --- | --- |
| Client write deadline (all attempts) | 2000 ms |
| Client read deadline (all attempts) | 1000 ms |
| Hikari connection wait | 500 ms |
| Postgres statement (`statement_timeout`; parallel query off for API connections) | 800 ms |
| JDBC socket read (server frozen or unreachable, where `statement_timeout` cannot fire) | 30 s |
| Kafka publish (broker ack) | ~1–3 s, then fallback |
| Resilience4j TimeLimiter: Postgres read / write / Kafka publish | 800 ms / 1.5 s / 4 s |
| Redis command | 200 ms |
| Retry backoff | exponential from 100 ms, x2, max 1 s, full jitter, max 4 attempts |

**Retries.** The gRPC channel retries from a service config (`client/RetryConfig`): only `UNAVAILABLE`, at most 4 attempts, inside the call's deadline. `DEADLINE_EXCEEDED` is never retried by the channel. For writes the client makes one more attempt with the same request, which the match id makes safe. The REST client applies the same rules to `503` and connection errors.

## 5. How to run

Requirements: JDK 21, Maven 3.9+, Docker.

```bash
docker compose up -d       # PostgreSQL 16 (:5432, database lb, user postgres), Redis (:6379), Kafka (:9092, KRaft)
mvn -DskipTests package
java -jar target/leaderboard-0.0.1-SNAPSHOT.jar  # Flyway creates the schema on first start
# test data, once (100k players, 500k matches = 1M match rows, ~40 s, ~0.3 GB + WAL):
docker exec -i leaderboard-postgres-1 psql -U postgres -d lb -v ON_ERROR_STOP=1 < db/seed/seed.sql
```

Connection settings can be overridden with `DB_URL`, `DB_USER`, `DB_PASSWORD`, `REDIS_HOST`, `REDIS_PORT`, `KAFKA_BOOTSTRAP` (default `localhost:9092`). The app starts without Kafka; only the async endpoints need it. The seed refuses to run on a database that already has players. The tuning size (`-v players=1000000 -v matches=10000000`) needs about 5 GB plus WAL. Postgres settings (from the DB tuning work, without replication; `max_wal_size` lowered to 1 GB) are in `db/postgres/postgresql.conf`; data lives in the compose volume `leaderboard_pgdata`.

```bash
curl "localhost:8080/v2/leaderboards/5/top?limit=3"               # 1st call: miss; repeats within 5 s: hit
docker exec leaderboard-redis-1 redis-cli PTTL top::5:3:0         # remaining TTL of that page
curl "localhost:8080/v2/leaderboards/5/players/40000/neighbors?radius=5"
curl -X POST localhost:8080/v2/leaderboards/5/matches -H 'Content-Type: application/json' -d '{
  "matchId":"6f1c7a52-6a43-4d0e-9a51-2b1f0f2d1a01","finishedAtMs":'$(date +%s000)',"durationMs":600000,
  "results":[{"playerId":40000,"scoreDelta":25,"isWin":true,"placement":1},
             {"playerId":40001,"scoreDelta":-25,"isWin":false,"placement":2}]}'
# repeat the same POST: same scores with "replayed": true; change a delta with the same matchId: 409
curl "localhost:8080/v2/players/40000/matches?limit=5"

# async: 202 at once, applied by the Kafka consumer a moment later
curl -i -X POST localhost:8080/v2/leaderboards/5/matches/async -H 'Content-Type: application/json' -d '{
  "matchId":"6f1c7a52-6a43-4d0e-9a51-2b1f0f2d1a02","finishedAtMs":'$(date +%s000)',"durationMs":600000,
  "results":[{"playerId":40000,"scoreDelta":25,"isWin":true,"placement":1},
             {"playerId":40001,"scoreDelta":-25,"isWin":false,"placement":2}]}'
curl -i localhost:8080/v2/matches/6f1c7a52-6a43-4d0e-9a51-2b1f0f2d1a02    # 200 once applied
docker exec leaderboard-kafka-1 kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group leaderboard-score-writer                             # LAG 0 = all applied
docker exec leaderboard-kafka-1 kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic match-results-dlt --from-beginning --property print.key=true --timeout-ms 5000   # dead letters
```

gRPC listens on `:9090` (server reflection is on: `grpcurl -plaintext localhost:9090 list`), REST on `:8080`.

**Tests** (Docker must be running for Testcontainers):

```bash
mvn test
```

| Test | What it proves |
| --- | --- |
| `RetryAndDeadlineTest` (in-process gRPC) | `UNAVAILABLE` is retried with the same match id and succeeds; retries stop at 4 attempts; client errors are never retried; a slow server fails with `DEADLINE_EXCEEDED` at the deadline, and the server sees the client's deadline |
| `GrpcErrorsTest` | transient failures, an open circuit breaker and a TimeLimiter timeout map to `UNAVAILABLE`; client mistakes, unknown ids, conflicts and closed boards never do |
| `KafkaAsyncIntegrationTest` (PostgreSQL 16 + Redis 7 + Kafka 7.5 in Testcontainers) | `202` and the consumer applies the match to Postgres **and** the Redis ZSET; requests that can never be applied get 4xx and are not published; the same match published 3 times changes the score once; unreadable and unknown-player records go to the dead-letter topic and the record behind them is still applied; **Postgres paused: the consumer retries and catches up**; **Kafka paused: the async submit falls back to a direct Postgres write (`200 applied`)**, the later retry through Kafka is a replay |
| `ResilienceIntegrationTest` (PostgreSQL 16 + Redis 7 + Kafka 7.5, containers paused) | **Postgres paused:** a write still gets `202 queued` when the cached leaderboard status is past its refresh time (the old status is kept), and a never-loaded status costs one bounded attempt, then 503; a sync write is answered within seconds (1.5 s TimeLimiter + the publish, not the 30 s socket timeout) with `202 queued` and applied by the consumer after the unpause; reads return the last answer with `X-Data-Stale`, an unknown one gets 503; `db-read` opens and then answers without calling Postgres, then half-opens and closes. **Kafka paused:** async write `200 applied`, `kafka` opens and goes straight to the fallback. **Both paused:** 503. **Redis paused:** `redis` opens after a few timeouts, then ZSET reads and `@Cacheable` go to Postgres with no wait, and it closes after the unpause |
| `LeaderboardServiceIntegrationTest` (PostgreSQL 16 + Redis 7 in Testcontainers, the real Flyway schema) | 16 concurrent attempts of one match apply once; a reused match id with another payload or another `finished_at` is rejected; score floor at 0 and `best_score`; closed / unknown boards and unknown players are rejected with nothing written; history paging; **Postgres and the Redis ZSET return the same order, ties and ranks** for top, pages, neighbours and rank; a loaded cache is updated by writes; **Redis paused: writes succeed, reads come from Postgres, the board is invalidated and rebuilt**; **`GET top` is cache-aside: a miss stores the page with the TTL, hits serve it (gRPC and REST), it expires and is recomputed**; errors are not cached; partition maintenance moves rows out of DEFAULT; gRPC and REST end to end |

**Benchmark** (against the running service with the default seed):

```bash
bash bench/run-bench.sh            # smoke + payload + wire + latency + chaos, writes bench/out/results.md
bash bench/run-bench.sh latency    # one part only; tune with BENCH_OPTS="-Dbench.duration=60 -Dbench.runs=5"
```

### Kubernetes: minikube + HPA + k6 (GitHub Codespaces)

The cluster runs in a Codespace, not on the laptop: minikube with Postgres, Redis, Kafka and up to 5 JVM pods needs about 10 GB of RAM. The Codespace config (`.devcontainer/devcontainer.json`) brings Docker-in-Docker, kubectl and minikube, and asks for a 4-core / 16 GB machine.

```bash
# 1. once the branch is on GitHub: Codespace on this branch, 4 cores / 16 GB
gh codespace create -R YernarISL/kbtu-high-load-sis2 -b sis4-monorepo -m standardLinux32gb
gh codespace ssh            # or open it in the browser / VS Code

# 2. in the Codespace: minikube + metrics-server, image, Postgres/Redis/Kafka, app (2 pods) + HPA, test data
bash k8s/deploy.sh          # ~10 min the first time (image build, seed)

# 3. load test: k6 inside the cluster, HPA and pod count logged every 5 s
bash k8s/load-test.sh       # ~10 min; log in k8s/out/load-<time>.log
PEAK_RPS=300 bash k8s/load-test.sh

# API from the Codespace terminal
kubectl -n leaderboard port-forward svc/leaderboard 8080:8080

# clean up (or just stop the Codespace)
minikube delete
```

| File | What it is |
| --- | --- |
| `Dockerfile` | multi-stage: Maven build (with Protobuf/gRPC code generation), then `eclipse-temurin:21-jre`, non-root, heap = 60% of the memory limit |
| `k8s/app.yaml` | ConfigMap (DB/Redis/Kafka addresses, warm-up), Deployment (2 replicas, requests 250m / 512Mi, limits 1 CPU / 768Mi, startup/liveness/readiness probes on the Spring Boot probe groups), Service (8080 REST, 9090 gRPC) |
| `k8s/hpa.yaml` | `autoscaling/v2`: CPU 50% of the request, min 2, max 5. Scale-up: up to 2 pods / 15 s at once; scale-down: 60 s after the load, 1 pod / 30 s (demo values) |
| `k8s/postgres.yaml`, `redis.yaml`, `kafka.yaml` | one instance each; Postgres on a PVC, Kafka in KRaft mode advertised as `kafka:9092` |
| `k8s/seed-job.yaml` | `db/seed/seed.sql` (100k players, 500k matches) once Flyway has created the schema |
| `k8s/k6/load.js`, `k8s/k6-job.yaml` | the load test, run as a Job in the cluster |
| `k8s/deploy.sh`, `k8s/load-test.sh` | the two commands above |

**Load profile** (`k8s/k6/load.js`, `ramping-arrival-rate`): 1 min warm-up at 1/4 of `PEAK_RPS` (default 200 req/s), 2 min ramp to the peak, 3 min at the peak, 1 min ramp down. Traffic mix: top pages 35%, player rank 20%, neighbours 20%, history 10%, match submit 15%. Thresholds: errors < 1%, p95 < 500 ms, p99 < 1 s.

**Why the details matter:**
- **k6 runs inside the cluster** and calls the Service, and every iteration opens a new connection (`noVUConnectionReuse`). The Service balances connections, not requests, so kept-alive connections (or a `kubectl port-forward`, which pins everything to one pod) would leave the new pods idle.
- **Warm-up before readiness** (`config/WarmUpRunner`, `LEADERBOARD_WARMUP_REQUESTS=300` in the ConfigMap). A cold JVM in a 1-CPU pod answers its first requests in 0.5–2 s, above the 800 ms read TimeLimiter: without the warm-up each pod added by the HPA opened its `db-read` breaker and answered 503 for its first seconds (30% errors in a 20 s check). With it, the pod becomes ready about 60 s after start (40 s start, 20 s warm-up) and answers in ~14 ms (p95) from its first request.
- **The HPA ignores pods that are not ready yet**, so the CPU spike of a starting JVM does not trigger more scale-up.

**The log** (`k8s/out/load-*.log`) has three kinds of lines: every 5 s a status line, `kubectl get hpa` itself whenever its status changes, and the k6 summary at the end:

```
[12:00:35 +00:35] HPA cpu 38%/50% (avg 95m) replicas 2->2 | pods ready 2/2 | 7k2pq=96m x9s4d=93m
[12:01:50 +01:50] HPA cpu 112%/50% (avg 281m) replicas 2->5 | pods ready 2/5 | 7k2pq=290m x9s4d=272m
[12:01:51 +01:51] kubectl get hpa: leaderboard   Deployment/leaderboard   cpu: 112%/50%   2   5   5   9m
[12:02:55 +02:55] HPA cpu 47%/50% (avg 118m) replicas 5->5 | pods ready 5/5 | ...
================ k6 summary ================
endpoint    requests  p95         p99         max
top         ...
ALL         ...
throughput: ... req/s, failed: ... %, dropped iterations: ...
```
(the numbers above show the format, not a measured run). The local check of the image (1 CPU, 768 MB, Postgres/Redis from compose) gave p95 13.8 ms, p99 24 ms, 0% errors at 7.5 req/s right after readiness.

## 6. Benchmark method

> **Note.** The method and results below were measured with the previous version (API v1, UUID schema, best-score writes, 100,000 players). They have not been re-run after the move to the tuned schema and API v2. `Bench.java` is updated for v2 (leaderboard 5, player 40,000, 1v1 `SubmitMatch` writes), so `bash bench/run-bench.sh` produces fresh numbers.

The harness is [`src/test/java/com/example/leaderboard/bench/Bench.java`](src/test/java/com/example/leaderboard/bench/Bench.java). It drives both protocols from one Java process with the **production clients** (deadlines and retries on), and it fully deserializes every response (Protobuf objects vs Jackson records), so both sides do the work a real caller does.

- Same machine, same data (the 100,000-player seed), same server process, same Redis and Postgres. One protocol at a time.
- Closed loop with 50 concurrent callers on both sides. gRPC multiplexes them over 10 HTTP/2 connections; REST uses the JDK HttpClient's HTTP/1.1 keep-alive pool (up to 50 connections). The connection model is part of the protocol comparison.
- No TLS on either side.
- Warm-up per scenario before measuring (JIT, caches, connections), then 3 measured runs; the tables show the median run values.
- Four scenarios: `top100` (large read), `neighbors` (small read, 11 entries), `rank` (tiny read, 1 entry), `submit` (write with a fresh idempotency key and match per call, random players and scores).
- Reads target player 40,000; benchmark writes skip that player, so read results stay stable.
- **Payload size**: the real response bodies of the running service, Protobuf vs JSON, raw and gzip.
- **Bytes on the wire**: a counting TCP proxy between client and server records every byte in both directions (headers, HTTP/2 frames, bodies) over 5,000 calls after warm-up, at 10 concurrent callers (bytes per call do not depend on concurrency).
- **Server CPU** is sampled from `/actuator/metrics/process.cpu.usage`; client CPU from the load generator's JVM.
- **Fault injection**: Redis is paused for 1 s during a submit run, with client retries on and off.

## 7. Results

Measured on one laptop (client, service, PostgreSQL and Redis on the same 4 cores); full output in
[`bench/out/results.md`](bench/out/results.md), per-run numbers in [`bench/out/bench-log.txt`](bench/out/bench-log.txt).

| setting | value |
|---|---|
| date | 2026-10-31T06:51:45.078067500Z |
| OS | Windows 10 10.0 (amd64), 4 logical CPUs, 12.8 GB RAM |
| JDK | Java HotSpot(TM) 64-Bit Server VM 21.0.10 |
| load | closed loop, 50 concurrent callers; gRPC over 10 HTTP/2 connections, REST over HTTP/1.1 keep-alive pool |
| timing | warm-up 10 s, then 5 runs x 20 s per scenario; table shows the median of the runs |
| client | the production clients in `client/` (deadlines + retries on), responses fully deserialized |

### Payload size (message body only)

Same data from the running service: Protobuf bytes from the gRPC response vs the REST response body.

| message | Protobuf B | JSON B | JSON / Protobuf | Protobuf gzip B | JSON gzip B |
|---|---:|---:|---:|---:|---:|
| GetTop response, 100 entries | 6666 | 11659 | 1.75x | 1313 | 1299 |
| GetTop response, 10 entries | 670 | 1162 | 1.73x | 242 | 255 |
| GetNeighbors response, 11 entries | 750 | 1312 | 1.75x | 260 | 271 |
| GetUserRank response, 1 entry | 70 | 122 | 1.74x | 63 | 105 |
| SubmitScore request (JSON body only) | 155 | 113 | 0.73x | 107 | 106 |
| SubmitScore response | 7 | 48 | 6.86x | 27 | 67 |

The SubmitScore JSON body leaves out the leaderboard id (in the URL path) and the idempotency key
(in the `Idempotency-Key` header), which Protobuf carries in the message. The wire table below includes them.

### Bytes on the wire per call

Counted by a TCP proxy between client and server: everything sent in both directions (HTTP headers,
HTTP/2 frames, bodies), steady state after 500 warm-up calls, averaged over 5000 calls at concurrency 10.
Both clients keep their connections open, so connection setup is excluded.

| call | gRPC up B | gRPC down B | gRPC total B | REST up B | REST down B | REST total B | REST / gRPC |
|---|---:|---:|---:|---:|---:|---:|---:|
| top100 | 79 | 6703 | 6783 | 145 | 11793 | 11938 | 1.76x |
| neighbors | 116 | 787 | 903 | 193 | 1420 | 1613 | 1.79x |
| rank | 111 | 107 | 218 | 168 | 229 | 397 | 1.82x |
| submit | 191 | 44 | 234 | 360 | 154 | 514 | 2.19x |

### Latency and throughput

50 concurrent callers, closed loop. p50/p95/p99 in ms, measured in the client around the full call
(serialize, send, server work, receive, deserialize). Median of 5 runs of 20 s each, after a 10 s warm-up.

| call | protocol | req/s | p50 ms | p95 ms | p99 ms | max ms | errors | server CPU | client CPU |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| top100 | gRPC | 3131 | 14.53 | 26.16 | 47.46 | 250.9 | 0 | 39% | 22% |
| top100 | REST/JSON | 2785 | 17.00 | 29.78 | 42.74 | 109.9 | 0 | 35% | 25% |
| neighbors | gRPC | 3731 | 12.75 | 20.52 | 29.61 | 104.5 | 0 | 36% | 19% |
| neighbors | REST/JSON | 3525 | 12.88 | 24.44 | 32.44 | 79.5 | 0 | 34% | 21% |
| rank | gRPC | 3920 | 12.02 | 19.82 | 29.29 | 77.3 | 0 | 35% | 19% |
| rank | REST/JSON | 3845 | 11.77 | 22.38 | 29.88 | 84.1 | 0 | 32% | 20% |
| submit | gRPC | 876 | 54.16 | 83.71 | 105.68 | 156.9 | 0 | 18% | 6% |
| submit | REST/JSON | 871 | 55.70 | 83.43 | 105.36 | 156.9 | 0 | 18% | 7% |

CPU is the average share of the whole machine (all cores) used by the server and the load generator process.

### Retries under a dependency failure

SubmitScore load for 8 s at concurrency 50; Redis is paused (`docker pause`) for 1 s starting at t = 3 s.
The server maps the Redis timeout to `UNAVAILABLE` / `503`; the client retries only those, reusing the idempotency key.

| protocol | client retries | successful writes | failed writes | error rate | failures by code | p99 ms | max ms |
|---|---|---:|---:|---:|---|---:|---:|
| gRPC | off | 5949 | 200 | 3.25% | {UNAVAILABLE=200} | 155 | 223 |
| REST/JSON | off | 5334 | 201 | 3.63% | {HTTP_503=201} | 135 | 175 |
| gRPC | on | 5646 | 0 | 0.00% | - | 161 | 1664 |
| REST/JSON | on | 5689 | 11 | 0.19% | {HTTP_503=11} | 130 | 1386 |

### Analysis

**Payload.** Protobuf is about 1.75x smaller than JSON for every read, because JSON repeats each field name in every entry (`"userId"`, `"username"`, ...) while Protobuf uses one-byte field tags. The gap is constant per entry, so it matters most for `top100` (6.7 KB vs 11.7 KB). After gzip both formats are about the same size (1.3 KB for `top100`): gzip removes exactly the repeated names that make JSON large, so gzip on REST closes the bandwidth gap but costs CPU on both sides. The one case where JSON is smaller is the `SubmitScore` request body, only because REST moves the board id into the URL and the idempotency key into a header; counted on the wire, REST is larger there too.

**Bytes on the wire.** Including headers and framing, REST sends 1.8x to 2.2x more bytes per call. The difference is largest for the small calls (`submit`: 514 B vs 234 B) because HTTP/1.1 resends its text headers on every request, while HTTP/2 compresses repeated headers with HPACK down to a few bytes. Our REST client sends very few headers; a browser or SDK with cookies, auth and user-agent headers would widen this gap.

**Latency and throughput.** For the large read (`top100`) gRPC delivered about 12% more requests per second (3,131 vs 2,785) with a 15% lower median latency (14.5 ms vs 17.0 ms), which is where serialization cost and payload size show. For the small reads (`neighbors`, `rank`) the protocols are within a few percent of each other: the cost is dominated by Redis, the profile cache and the JVM, not by the wire format. Writes are identical (about 875 req/s, p50 55 ms) because the PostgreSQL transaction (idempotency insert, score event, upsert, commit with fsync) dominates. Tail latency (p99) is similar on both sides; the gRPC `top100` max of 251 ms is a single outlier (GC or scheduling on the shared laptop). Server CPU per request is slightly lower for gRPC (39% CPU for 3,131 req/s vs 35% for 2,785 req/s, about the same per call), so the gain comes mostly from fewer bytes and multiplexed connections rather than cheaper processing. With client, server and databases sharing 4 cores, these absolute numbers are a lower bound; the relative differences are the meaningful result.

**Capacity check against the SLS1 estimate.** The estimate assumed 2,000 reads/s at 5 KB and 5,000 writes/s at 0.5 KB. With the measured `top100` wire sizes, 2,000 reads/s cost **13.6 MB/s with gRPC vs 23.9 MB/s with REST/JSON** (the 10 MB/s estimate was low, because a 100-entry page is 6.7 KB, not 5 KB). For 5,000 writes/s the inbound traffic is **0.96 MB/s with gRPC vs 1.8 MB/s with REST** (191 B vs 360 B per request). gRPC therefore cuts read bandwidth by about 43% and write bandwidth by about 47%, or the same as REST plus gzip for reads without its CPU cost.

**Retries under failure.** Pausing Redis for 1 s made about 3.5% of writes fail on both protocols when the client did not retry: every write in that window got `UNAVAILABLE` / `503` although its score was already committed in PostgreSQL, so the caller could not tell whether it counted, and the Redis ranking could miss it. With retries on, the gRPC client lost **no writes** and the REST client lost 11 of 5,700 (0.19%), those whose four attempts all fell inside the 1 s pause. The retried writes were recognised as replays by their idempotency key, so none was applied twice, and the retry repaired the Redis ranking. The price is tail latency during the outage (max about 1.4 to 1.7 s, still inside the 2 s write deadline). An earlier run of this benchmark also exposed a real bug: a connection-pool timeout while opening a transaction (`CannotCreateTransactionException`) was mapped to `INTERNAL` and therefore not retried; it is now `UNAVAILABLE` / `503` and pinned by `GrpcErrorsTest`.

**Conclusion.** gRPC's main measurable advantage for this service is size: 1.75x smaller messages and about 2x fewer bytes on the wire, which translates into higher throughput only where payloads are large (`top100`). For small calls and writes, the backend (Redis, PostgreSQL) dominates and the protocols perform the same. The other reasons for choosing gRPC are functional rather than speed: deadline propagation, a declarative retry policy, a typed contract shared by client and server, and server streaming for the live table (`WatchTop`) on the same connection.

## 8. Limitations and next steps

- **No TLS or authentication yet.** Both would be added at the gateway (mTLS between gateway and service) and apply equally to both protocols.
- **Async rejections are not reported to the client.** A match moved to the dead-letter topic stays `404` on `GET /v2/matches/{id}`; a status table (or a reply topic) would let the client see why. Dead letters are replayed by hand after the cause is fixed.
- **gRPC does not flag stale reads** (REST has `X-Data-Stale`); a response header in the gRPC metadata would do it.
- **Retries at two layers** (client: up to 4 attempts on `UNAVAILABLE`; server: 2 attempts on fast failures) can multiply under an outage; the server's open breakers keep this cheap, because the retried calls fail at once.
- **One Kafka broker** in dev (replication factor 1). Production needs 3 brokers, `replication.factor=3`, `min.insync.replicas=2`.
- **Top pages can be up to one TTL (5 s) old**; `WatchTop` is the live view. Evicting pages on every write would need a key scan per write.
- **Rank on the write path** is returned only when the ZSET is loaded (0 otherwise), because the Postgres rank query is O(rank).
- **Season end**: a job should mark the season inactive, compute final ranks (`rank() OVER (ORDER BY score DESC, player_id DESC)` over the same index) and store rewards.
- **Old partitions** are never dropped; a retention job can `DETACH` + `DROP` a month in milliseconds.
- **WatchTop is per instance.** With several replicas, `ScoreChanged` should be fanned out through Redis Pub/Sub or Kafka.
- **Hot-board sharding.** One ZSET per board; keys already use a Redis Cluster hash tag (`lb:{id}`).
- **Kubernetes:** Flyway still runs in every pod (its lock makes that safe); a Job or init container would be cleaner. Postgres, Redis and Kafka are single instances without a Secret (trust auth) — fine for minikube, not for production. Kafka consumers scale with pods only up to the partition count (3); pods beyond that have idle consumers.

## 9. Repository layout

```
src/main/proto/leaderboard/v2/leaderboard.proto   gRPC contract
src/main/java/com/example/leaderboard/
  core/        LeaderboardCore (matches, reads with fallback), RankingCache (Redis ZSET + Lua),
               RankingCacheLoader (warm-up, rebuild, invalidation), TopCache (@Cacheable top pages),
               LeaderboardCatalog, ProfileCache, PartitionMaintenance, Models
  entity/      JPA entities of the tuned schema (Player, Season, Leaderboard, LeaderboardEntry, MatchResult)
  repository/  Spring Data repositories with the tuned queries; MatchWriter (write path in SQL)
  config/      CacheConfig (Spring Cache on Redis, TTL), CircuitBreakerCache (Redis cache behind the breaker),
               WarmUpRunner (JIT warm-up before readiness)
  resilience/  ResilientLeaderboard (API facade with fallbacks), Resilience (Retry + CircuitBreaker + TimeLimiter),
               ResilienceConfig, Failures (what counts as a dependency failure)
  kafka/       MatchPublisher (async submit), MatchConsumer (applies matches), MatchEvent, KafkaConfig (topics, DLT, retries)
  grpc/        LeaderboardGrpcService, GrpcErrors, Deadlines, TopBroadcaster (WatchTop), Pb
  rest/        LeaderboardRestController, RestErrors
  client/      LeaderboardClient (gRPC), RestLeaderboardClient, RetryConfig
src/main/resources/db/migration/V1__schema.sql   Flyway: tuned schema + partition function
db/seed/seed.sql                                 test data (psql, not a migration)
db/tuning/                                       original before/after tuning scripts (reference)
src/test/java/com/example/leaderboard/           tests; bench/Bench.java benchmark harness
compose.yaml                                     PostgreSQL, Redis and Kafka for local runs
Dockerfile, .dockerignore                        application image
k8s/                                             Kubernetes manifests, deploy.sh, load-test.sh, k6/load.js
.devcontainer/devcontainer.json                  GitHub Codespace: Docker-in-Docker, kubectl, minikube
db/postgres/postgresql.conf                      PostgreSQL settings (tuned)
```
