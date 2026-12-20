# ADR-013: Real-Time Push of Committed State over STOMP/WebSocket

## Context

Phase 5 adds a live factory-floor dashboard. Operators need to see alert transitions and machine state changes without refreshing. The data already exists: the Kafka consumer writes telemetry, the latest-state projection and alerts in one transaction (ADR-003, ADR-010), and the REST API serves snapshots (`GET /api/v1/machine-states`, `GET /api/v1/alerts?status=ACTIVE,ACKNOWLEDGED`). What is missing is a way to tell browsers that something changed.

Four constraints shape the design:

1. **Browsers must never see uncommitted data.** A state change or alert that is later rolled back (constraint violation, optimistic-lock conflict, database failure) must not reach a screen.
2. **A slow browser must not slow the telemetry pipeline.** The events are produced on the Kafka consumer thread. If pushing to a browser can block that thread, a frozen browser tab delays persistence and alert evaluation for every machine on that partition.
3. **Clients must be able to recover from missed messages.** Pushes are sent after the commit and the Kafka offset is then acknowledged, so a lost push is never redelivered.
4. **The deployment is a single instance on a known network** (ADR-011), and the target environment may be closed (no CDN, no external services).

## Decision

### 1. Transport: STOMP over plain WebSocket, in-memory simple broker

- One endpoint, `/ws`, raw WebSocket without SockJS (`spring-boot-starter-websocket`). Browsers on the target network support WebSocket, so the fallback adds code without benefit.
- Spring's in-memory simple broker serves two global topics: `/topic/alerts` and `/topic/machine-states`. There is no application destination prefix (`/app`): browsers only subscribe, and operator actions such as acknowledge stay on REST.
- STOMP was chosen over Server-Sent Events for its subscription and destination model (topic routing, per-subscription delivery, a broker abstraction), and because it leaves a path to an external broker relay if more than one instance is ever needed (see Limits). SSE would also have worked for this one-way push with no new dependency; that trade-off is accepted.

### 2. Only committed changes are pushed

- The `state` and `alert` modules publish their own immutable event records as Spring application events inside the transaction: `MachineStateEvent` from `MachineStateService` on every created or applied projection update, and `AlertEvent` (`CREATED`, `UPDATED`, `ACKNOWLEDGED`, `RESOLVED`) from `AlertService`.
- `realtime/RealtimeEventPublisher` listens with `@TransactionalEventListener(phase = AFTER_COMMIT)` and forwards each event with `SimpMessagingTemplate`. A rolled-back transaction delivers nothing (`RealtimeEventPublisherIntegrationTest`). A plain `@EventListener` would push the change before the commit, including changes that are later rolled back (verified as a break experiment).
- Dependency direction is `realtime -> state, alert`. The domain modules know nothing about WebSocket.
- `MachineStateService` uses `saveAndFlush` so the event carries the version that is actually committed (ADR-008).

### 3. Delivery is best-effort; REST is the source of truth

- Push is at-most-once. A push lost after the commit is not retried: the database commit and the Kafka acknowledgement have already happened.
- Spring runs AFTER_COMMIT listeners in `afterCompletion` and only logs their exceptions (verified in spring-tx 6.2.19), so a push failure cannot fail the transaction, return 500 from `POST /alerts/{id}/acknowledge`, or trigger a Kafka retry. `RealtimeEventPublisher` still catches `RuntimeException` itself. That keeps the guarantee in our code, because a `BEFORE_COMMIT` phase or `fallbackExecution` would propagate the exception, and it lets us log with correlation fields (`alertId`, `machineId`, `version`).
- Clients load a REST snapshot on connect and on every reconnect, then apply pushed deltas. Each payload carries `version`, so a client discards stale or reordered messages.
- **Gap detection is a client requirement.** `MachineStateEvent.version` increases by one for each committed projection update of a machine, so a jump (for example 41 to 44) tells the client to re-read that machine over REST. A missed `UPDATED`/`ACKNOWLEDGED`/`RESOLVED` alert event can be detected the same way. A missed `CREATED` cannot, because the client has never seen that alert. The dashboard therefore re-reads the open-alert list after every reconnect and periodically.

### 4. Wire contract

The event records are serialized as JSON and sent as they are, so the records are the wire contract. Changes follow the REST rules in this repository: additive and backward compatible (new nullable fields are fine; renames and removals need a documented migration). Approximate frame sizes, STOMP headers included: `MachineStateEvent` ~380 bytes, `AlertEvent` ~510 bytes.

The client-facing description of both payloads, the topics and the client responsibilities is in [docs/realtime-api.md](../realtime-api.md).

### 5. Inbound hardening

- **Origin allowlist** (`platform.realtime.allowed-origins`, `REALTIME_ALLOWED_ORIGINS`, default `http://localhost:5173`, never `*`). Browsers send an `Origin` header with the handshake but do not apply CORS to WebSocket, so the server rejects other origins with 403.
- **`InboundFrameGuard`** on `clientInboundChannel` allows only `CONNECT`, `STOMP`, `SUBSCRIBE`, `UNSUBSCRIBE`, `DISCONNECT` and heartbeats. Without it, a client `SEND` to `/topic/**` is routed straight to the simple broker and broadcast to every subscriber (spoofed alerts). Rejections raise `ClientFrameRejectedException`, a `MessagingException` with a fixed message, so the client gets a generic ERROR frame and internals are not exposed.
- Neither is authentication: a client that omits `Origin` (for example curl) can still connect and subscribe. See Limits.

### 6. Slow clients: per-session limits

Spring wraps every session in a `ConcurrentWebSocketSessionDecorator`. Only one thread writes to a session at a time. A thread that finds a write already in progress adds its message to that session's buffer and returns at once, so one stuck browser holds at most one sending thread, however many messages are addressed to it. The buffer is bounded by two limits, now set explicitly instead of relying on Spring's defaults:

| Property | Env var | Default | Role |
|---|---|---|---|
| `platform.realtime.send-time-limit` | `REALTIME_SEND_TIME_LIMIT` | `10s` | **Policy.** A browser whose current write has been stuck longer than this is closed. |
| `platform.realtime.send-buffer-size-limit` | `REALTIME_SEND_BUFFER_SIZE_LIMIT` | `512KB` | **Memory cap** per browser for messages queued behind a stuck write. |

- When either limit is exceeded, the session is marked unreliable, its queued messages are dropped, and `SubProtocolWebSocketHandler` closes it with status 4500 (`SESSION_NOT_RELIABLE`). The client reconnects and re-reads the snapshot.
- The time limit is checked only when the next message for that session arrives. There is no timer (`SlowClientSessionLimitsTest` pins this and the buffer behaviour across Spring upgrades).
- Neither value depends on the number of machines. At today's traffic (one sensor, one message per second, ~400 bytes) the buffer would take ~22 minutes to fill, so the time limit always trips first. With 1,000 sensors on a global topic it would fill in ~1.3 s and start closing healthy browsers. The answer then is to send less (see Scaling path), not to raise the cap: 512 KB × 100 browsers is ~50 MB of heap in the worst case.
- `RealtimeWebSocketIntegrationTest` verifies that the configured values reach the handler, using values that differ from Spring's defaults so the test fails if the configuration is not applied.

## Consequences

- Browsers see only committed state, and a failed push never affects persistence, REST responses or Kafka processing.
- The dashboard must implement snapshot-on-connect, version-based deduplication and gap detection. Push alone is not a complete data source.
- A browser that stalls loses its connection after about 10 s and must reconnect. This is by design.
- Messages to the same session may arrive out of order: `clientOutboundChannel` is a thread pool and `preservePublishOrder` is not enabled. The `version` field lets the client discard older messages, so ordering is not enforced on the server.
- One new dependency, `spring-boot-starter-websocket`.

## Limits and known gaps

- **Isolation holds only while stuck browsers < `clientOutboundChannel` threads.** The default pool is `availableProcessors() * 2` threads with an unbounded queue, so it never grows beyond that size. Each stuck browser holds one thread inside a blocking socket write. If every thread is stuck, messages for healthy browsers wait in the shared executor queue. The per-session limits cannot help then, because they are checked inside `sendMessage` and no thread is free to run it. Tomcat releases a stuck write after its blocking send timeout (`org.apache.tomcat.websocket.BLOCKING_SEND_TIMEOUT`, default 20 s in tomcat-embed-websocket 10.1.55), not after our 10 s. Spring's documentation warns that closing the session may not close the socket immediately. Accepted for now: there is a single operator screen. Trigger to revisit: the expected number of concurrent browsers approaches the pool size.
- **Bounding that queue has a trap.** Choosing a bounded queue with the default `AbortPolicy` does not drop messages. `ExecutorSubscribableChannel` catches `RejectedExecutionException` and runs the send on the calling thread. `brokerChannel` has no executor, so the caller is the Kafka consumer thread, which would then do socket writes to browsers that may be stuck, and telemetry lag would build up. A bounded queue must use a policy that does not throw (`DiscardOldestPolicy` or `DiscardPolicy`), set through a custom executor in `configureClientOutboundChannel`. Of "consumer never blocks", "bounded memory" and "no push is lost", only two can hold under overload. This design keeps the first two and gives up the third. Gap detection and REST compensate for it.
- **Single instance only.** The simple broker is in memory. With two instances, the telemetry consumer group splits partitions between them, so each instance pushes only the changes it committed, and only to its own browsers. A REST acknowledge on instance B never reaches a browser connected to A. Scaling out needs fan-out: a STOMP broker relay (RabbitMQ or ActiveMQ) or a per-instance fan-out subscription.
- **No authentication or authorization** on the WebSocket or on acknowledge (backlog #7). The origin check stops cross-site browser pages, not scripts or other clients. On EC2 the instance is reachable only from the operator's IP (ADR-011).
- **Observability:** Spring Boot already exports `clientOutboundChannelExecutor` metrics through Micrometer (`executor.queued`, `executor.active`, `executor.pool.size`). The `brokerChannelExecutor` metrics are always zero because that channel has no executor. The Grafana dashboard plots `executor_queued_tasks` and `executor_active_threads` for `clientOutboundChannelExecutor` in the "Real-Time Push (WebSocket)" row; a sustained rise in queued sends is the signal that slow browsers are costing heap. `WebSocketSessionMetrics` exports two values that Spring only counts in `WebSocketMessageBrokerStats`: `websocket_sessions_active` (gauge, currently connected sessions) and `websocket_sessions_limit_exceeded_total` (counter, sessions closed for exceeding the send time or buffer size limit). Both are read from the stats at scrape time and report NaN if the stats are unavailable. The same row plots them, the counter as `increase(...[5m])` because it is cumulative and resets to zero on restart. Any non-zero close count means a browser was too slow and had to reconnect.

## Scaling path (not implemented)

If browser count or event volume grows, in order of preference:

1. **Conflation:** `MachineStateEvent` is a latest-state projection, so older queued states for the same machine are worthless once a newer one exists. Keep only the latest per machine per session. Alert events are lifecycle transitions and are not conflated.
2. **Per-machine topics or filtered subscriptions:** browsers subscribe only to the machines they display.
3. **Sampling:** push each machine's state at most every N ms.
4. **Outbound pool:** size it for the expected number of stuck clients, bound its queue with a discard policy (see above), and lower Tomcat's blocking send timeout.
5. **Broker relay:** for more than one instance.

## Alternatives considered

- **Server-Sent Events (`SseEmitter`):** would fit the one-way flow with no new dependency. Not chosen because of the pub/sub model and the broker-relay path; SSE remains a valid option.
- **Polling the REST snapshot:** simple and stateless, but the delay depends on the poll interval and every browser re-reads the full state each time. Rejected for a live dashboard. The snapshot is still used on connect.
- **Browser subscribing to Mosquitto over MQTT-over-WebSocket:** rejected. It shows raw, unvalidated device messages, skips sensor-to-machine resolution and deduplication, and exposes data that may never be committed.
- **`@EventListener` (no transaction phase):** rejected. It pushes before the commit, including changes that are later rolled back.
- **External STOMP broker relay now:** adds a service to operate without a current need. It is the multi-instance path.
- **SockJS fallback:** unnecessary for modern browsers on a known network.
- **Loading the STOMP client from a CDN:** rejected for the frontend. A closed network has no CDN, so the client library is bundled.
- **`OverflowStrategy.DROP` for the session buffer:** keeps a stuck session alive while silently discarding its oldest messages. Rejected: closing the session makes the client reconnect and re-read the snapshot, which is easier to reason about than a session that is open but missing data.
