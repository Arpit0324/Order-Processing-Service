# Order Processing System - Project Overview

Owner's guide to the system: what it does, how each service works, why it was designed this way, and the questions people most often ask about it.

---

## 1. Project Summary (short form)

Use these points for a resume, a project intro, or the first slide of a walkthrough.

- **Built an event-driven, polyglot microservices platform** for the full order lifecycle (create, confirm, cancel, fulfil, return, refund) with 4 services: API Gateway, Order, Inventory, and Notification. The services talk to each other through 9 Kafka topics.
- **Modelled orders as event-sourced actors** (Scala 3 + Apache Pekko Persistence): each order is a persistent actor with a 7-state machine, a 15-minute SLA auto-cancel timer, and a full audit trail rebuilt from the event journal.
- **Handled stock under concurrency with a reactive Kafka pipeline** (Pekko Streams with backpressure). It uses optimistic locking with retries, a Redis cache-aside layer, and saga compensation (`order.cancel.requested`) when stock runs out.
- **Built notification delivery with at-least-once guarantees** (Java 21 + Spring Boot + Pekko actors): manual Kafka offset commits, idempotent consumption on `eventId`, `@RetryableTopic` with exponential backoff, a DB-backed dead-letter store, and Resilience4j circuit breakers. The whole system ships on Kubernetes with HPA, health probes, and Prometheus metrics.

**Tech stack:** Java 21, Scala 3.4, Spring Boot 3.3, Spring Cloud Gateway, Apache Pekko (Typed, Persistence, Streams, HTTP, Kafka Connectors), Apache Kafka, PostgreSQL 16, Redis 7, Slick, Spring Data JPA, Flyway, Resilience4j, JJWT (RS256), Circe, Jackson, Micrometer + Prometheus, Docker Compose, Kubernetes (Deployments, HPA, Ingress), GitHub Actions, SBT + Maven.

**Main highlights:**

| Highlight | Where it lives |
|---|---|
| Event sourcing + CQRS read model | order-service (`OrderActor`, `order_events` journal, `orders` table) |
| Saga with compensation | inventory-service publishes `order.cancel.requested` on insufficient stock |
| Optimistic locking + retry | inventory-service `UPDATE ... WHERE version = ? AND quantity - reserved_qty >= ?` |
| Backpressure-aware streaming | inventory-service `RestartSource` + `committableSource` + `mapAsync(4)` |
| At-least-once + idempotency | notification-service manual ack + unique index on `(event_id, template, channel)` |
| Retry, DLT, and replay | `@RetryableTopic` (3 attempts) + `@DltHandler` writing to `dead_letter_notifications` |
| Edge security and resilience | api-gateway JWT RS256, Redis rate limit, per-route circuit breakers, uniform error envelope |
| Polyglot with shared contracts | `shared` module (Scala) defines events; Java services verify them with contract tests |

---

## 2. Architecture

```mermaid
graph TD
    Client[Client] --> GW["API Gateway :8080<br/>Java 21, Spring Cloud Gateway"]
    GW --> OS["Order Service :8081<br/>Scala 3, Pekko Persistence"]
    GW --> IS["Inventory Service :8082<br/>Scala 3, Pekko Streams"]
    GW --> NS["Notification Service :8083<br/>Java 21, Spring Boot + Pekko"]
    GW -. rate limit .-> R[(Redis)]
    OS -- order.created / cancelled / returned / refund.requested --> K{{Kafka}}
    K -- order.created / cancelled / returned --> IS
    IS -- inventory.updated / order.cancel.requested --> K
    K -- order.* events --> NS
    NS -- notif.sent --> K
    OS --> PG1[(ops_orders)]
    IS --> PG2[(ops_inventory)]
    IS --> R
    NS --> PG3[(ops_notifications)]
```

**Design principles**

- **Database per service.** One Postgres instance with 3 logical databases (`ops_orders`, `ops_inventory`, `ops_notifications`). No service reads another service's tables.
- **Async by default.** Services coordinate through Kafka events, not synchronous REST calls between services. The only synchronous path is client to gateway to service.
- **Single source of truth for contracts.** All event schemas live in `shared/src/main/scala/com/ops/shared/events/KafkaEvents.scala`. Every event carries `eventId`, `eventVersion`, `occurredAt`, and `traceId`.
- **Traceability.** The gateway creates `X-Trace-Id`, which flows into service logs and Kafka events.

### Kafka topics

| Topic | Producer | Consumers |
|---|---|---|
| `order.created` | order-service | inventory-service, notification-service |
| `order.cancelled` | order-service | inventory-service, notification-service |
| `order.returned` | order-service | inventory-service, notification-service |
| `order.return.requested` | order-service | - |
| `refund.requested` | order-service | (future payments service) |
| `inventory.updated` | inventory-service | (intended: order-service, see section 6) |
| `order.cancel.requested` | inventory-service | notification-service (intended also: order-service) |
| `notif.sent` | notification-service | - |
| `*.DLT` | Spring Kafka retry | notification-service `@DltHandler` |

---

## 3. Services in Detail

### 3.1 API Gateway (Java 21, Spring Cloud Gateway)

**Purpose:** the single entry point. It handles cross-cutting concerns so the business services don't have to.

**How a request flows**

1. `JwtAuthFilter` validates the RS256 Bearer token, rejects bad tokens with 401, and injects `X-User-Id`. Swagger, API docs, and health endpoints skip this check.
2. `RequestLoggingFilter` creates or forwards `X-Trace-Id` and logs method, path, user, status, and latency.
3. `RateLimitFilter` runs Redis `INCR ops:ratelimit:{ip}` with a 60s TTL and returns 429 above 100 requests per minute. **It fails open if Redis is down**, so availability wins over strict limiting.
4. Route match, then a Resilience4j circuit breaker (10-call window, 50% failure threshold, 30s open, 3 half-open probes, 5s timeout). GET requests are retried on 502/503. The notification route uses relaxed settings (60% threshold, 60s open).
5. `ErrorResponseFilter` rewrites raw HTML or plain-text 5xx responses from downstream into a JSON envelope. `GlobalErrorWebExceptionHandler` maps `ConnectException` to 502, timeouts to 504, and everything else to 500.
6. `FallbackController` returns 503 `SERVICE_UNAVAILABLE` when a breaker is open.

**Error envelope:** `{ error, message, traceId, timestamp, status }`. Every client error has the same shape.

**Routes:** `/api/orders/**` goes to order-service, `/api/inventory/**` to inventory-service, `/api/notifications/**` to notification-service. Swagger UI aggregates all specs at `/swagger-ui.html`.

---

### 3.2 Order Service (Scala 3, Pekko Typed + Persistence)

**Purpose:** owns the order lifecycle. It is the system of record for what happened to an order.

**Core design: one event-sourced actor per order**

- `OrderSupervisor` routes each command to a child actor named by `orderId`, spawning it on demand.
- `OrderActor` is an `EventSourcedBehavior`: **command, then validate against current state, then persist event, then apply to state, then reply.** On restart, state is rebuilt by replaying the journal. A snapshot is taken every 20 events (2 kept), so replay stays fast.
- A supervisor strategy restarts the actor with backoff (1s to 30s) on failure.
- An **SLA timer** starts when an order is created. If the order is still `PENDING` after 15 minutes, the actor persists `OrderCancelled("SLA_TIMEOUT")`. The timer is cancelled on confirm or cancel.

**State machine**

```mermaid
stateDiagram-v2
    [*] --> PENDING: CreateOrder
    PENDING --> CONFIRMED: ConfirmOrder
    PENDING --> CANCELLED: CancelOrder / SLA timeout
    CONFIRMED --> FULFILLED: FulfillOrder
    CONFIRMED --> CANCELLED: CancelOrder
    FULFILLED --> RETURN_REQUESTED: RequestReturn
    RETURN_REQUESTED --> RETURNED: ApproveReturn
    RETURN_REQUESTED --> FULFILLED: RejectReturn
```

Invalid transitions return `OrderRejected` with a reason instead of throwing. `OrderCancelled` records `wasConfirmed`, so inventory knows whether there is a reservation to release.

**Storage (CQRS)**

- Write side: `order_events` (journal) and `order_snapshots` (snapshots) via Pekko Persistence JDBC.
- Read side: the `orders` table, written through Slick for list and query endpoints (`GET /orders?customerId=`).

**API:** `POST /orders`, `GET /orders/{id}`, `GET /orders?customerId=`, `DELETE /orders/{id}`, `POST /orders/{id}/return`, `PUT /orders/{id}/return/approve|reject`, `GET /health`.

**Kafka:** produces `order.created`, `order.cancelled`, `order.returned`, and `refund.requested`.

---

### 3.3 Inventory Service (Scala 3, Pekko Streams)

**Purpose:** owns stock levels and reservations, and reacts to order events.

**Reactive pipeline** (`InventoryStream`)

```
Kafka (order.created | order.cancelled | order.returned)
  -> RestartSource.onFailuresWithBackoff (3s..30s, max 10 restarts/min)
  -> Consumer.committableSource (auto-commit OFF, max.poll.records=100)
  -> mapAsync(parallelism = 4)  -- route by topic
  -> Committer.sink (batch 500 / 5s)  -- commit only after processing succeeds
```

- `order.created` reserves every item. If every item is reserved, it publishes `inventory.updated (RESERVED)`. If any item fails, it rolls back the items already reserved and publishes `order.cancel.requested`. **This is the saga compensation step.**
- `order.cancelled` releases the reservation, but only if `wasConfirmed` is true.
- `order.returned` restocks the items and publishes `inventory.updated (RESTOCKED)`.
- Messages that fail to deserialize are logged and committed, so a malformed message can't block the partition forever (a "poison pill"). Processing failures are not committed, so the stream restarts and reprocesses them.

**Concurrency control: optimistic locking**

```sql
UPDATE inventory
SET reserved_qty = reserved_qty + :qty, version = version + 1
WHERE product_id = :id AND version = :expectedVersion
  AND quantity - reserved_qty >= :qty
```

If 0 rows are updated, either the version changed or stock is insufficient. The service retries up to 3 times. This is safe across multiple pods without row locks held across round-trips.

**Idempotency:** `UNIQUE(order_id, product_id)` on `inventory_reservations` (migration V2) stops a replayed `order.created` from reserving twice.

**Cache:** Redis cache-aside, key `ops:inventory:{productId}`, 300s TTL, invalidated on write. It fails open to Postgres if Redis is down.

**API:** `GET /inventory`, `GET /inventory/{productId}`, `PUT /inventory/{productId}/stock`, `POST /inventory/reserve`, `GET /health`.

---

### 3.4 Notification Service (Java 21, Spring Boot 3 + Pekko Typed)

**Purpose:** sends customer notifications (email, SMS) for order lifecycle events, reliably and exactly once from the customer's point of view.

**Flow**

```mermaid
flowchart TD
    K[Kafka order.* topics] --> C["NotificationConsumer<br/>@KafkaListener, MANUAL ack<br/>@RetryableTopic 3x, backoff 1s x2"]
    C --> S["NotificationServiceImpl (@Transactional)"]
    S --> I{"eventId + template + channel<br/>already exists?"}
    I -- yes --> ACK[skip, ack]
    I -- no --> DB[(save PENDING record)]
    DB --> D["NotificationDispatcher<br/>synchronous ask, 10s timeout"]
    D --> RT[NotificationRouter actor]
    RT --> E["EmailNotificationActor pool x4"]
    RT --> SM["SmsNotificationActor pool x2"]
    E --> P["NotificationProvider<br/>SMTP or Stub, Resilience4j breaker"]
    SM --> P
    S --> NS["publish notif.sent"]
    C -. retries exhausted .-> DLT["@DltHandler -> dead_letter_notifications"]
```

**Reliability guarantees, layer by layer**

| Failure | What happens |
|---|---|
| Same event delivered twice | Checked with `existsByEventIdAndTemplateAndChannel`. A unique partial index catches races between pods (`DataIntegrityViolationException` is treated as a duplicate). |
| Delivery fails | The exception propagates, the transaction rolls back the PENDING row, nothing is acked, and `@RetryableTopic` redelivers. |
| 3 retries exhausted | The message goes to `<topic>.DLT`, and `@DltHandler` stores topic, partition, offset, key, payload, exception, and traceId for replay. |
| Provider outage | Resilience4j breakers `emailProvider` / `smsProvider` (50% over 10 calls, 30s open) stop the service from hammering a dead SMTP server. |
| FAILED records left over | `NotificationRetryJob` re-sends them every 5 minutes, up to 5 attempts. |
| Missing recipient data | Events carry optional `customerEmail` / `customerPhone`. `RecipientResolver` falls back to a placeholder in dev. |

**Why actors inside Spring?** Channel actors give isolated, pooled workers per channel (4 email, 2 SMS) and a clean extension point: a new channel means a new command record plus a new actor. The **synchronous ask** keeps the Kafka offset tied to the real delivery outcome. Fire-and-forget `tell` would ack messages that were never delivered.

**Templates:** `ORDER_CONFIRMED`, `ORDER_CANCELLED`, `ORDER_CANCELLED_OUT_OF_STOCK`, `RETURN_APPROVED`, `REFUND_INITIATED`.

**Observability:** liveness and readiness groups, with custom `KafkaHealthIndicator` and `ActorSystemHealthIndicator`. Prometheus gauges: `notification.records.pending`, `notification.records.failed`, `notification.deadletter.count`.

**API:** `GET /notifications?orderId=`, `GET /notifications/{id}`.

---

### 3.5 Shared Module (Scala 3)

Event case classes, Circe codecs, and value objects (`Money`, `ItemLine`, `ShippingAddress`). The schema evolution rule: **never change existing field names or types.** Bump `eventVersion` or add a V2 class, have consumers handle both during rollout, then remove the old one. Java consumers use Jackson. `EventContractTest` in notification-service checks the JSON fixtures, so Scala-to-Java drift fails CI.

---

## 4. End-to-End Flows

**Happy path: place an order**

1. Client calls `POST /api/orders` with a JWT. The gateway authenticates, rate-limits, adds a trace ID, and routes the request.
2. `OrderActor` persists `OrderCreated` (state `PENDING`) and starts the 15-minute timer. The read model is updated, and `order.created` is published.
3. Inventory reserves stock (optimistic lock) and publishes `inventory.updated (RESERVED)`.
4. Notification sends `ORDER_CONFIRMED` (email and SMS) and publishes `notif.sent`.

**Out of stock (saga compensation)**

1. Inventory fails to reserve at least one item, rolls back any partial reservations, and publishes `order.cancel.requested`.
2. Notification sends `ORDER_CANCELLED_OUT_OF_STOCK`.
3. Intended next step: order-service consumes the event and cancels the order. Today the 15-minute SLA timer is the backstop (see section 6).

**Return**

1. `POST /orders/{id}/return` moves the order from `FULFILLED` to `RETURN_REQUESTED`. Ops approves it, which moves it to `RETURNED`.
2. `order.returned` and `refund.requested` are published.
3. Inventory restocks the items. Notification sends `RETURN_APPROVED` and `REFUND_INITIATED`.

---

## 5. Build, Run, Deploy

| Concern | How |
|---|---|
| Build | SBT for Scala (`shared`, `order-service`, `inventory-service`); Maven for Java (`api-gateway`, `notification-service`) |
| Local run | `docker-compose up` brings up Postgres 16, Redis 7, Kafka (cp-kafka 7.6.1), a one-shot `kafka-init` that creates the 9 topics, Kafka UI, and all 4 services |
| DB migrations | Flyway in every service (`db/migration/V*.sql`) |
| CI | GitHub Actions: Scala and Java test jobs run in parallel, JUnit reports are published as PR checks, and stale runs are cancelled |
| Kubernetes | `k8s/` holds a namespace, Deployments, Services, a ConfigMap, Secrets, and an Ingress to the gateway |
| Autoscaling | HPA at 70% CPU: gateway 2-6, order 2-10, inventory 2-12, notification 2-8 replicas. KEDA Kafka-lag scalers are drafted but commented out. |

---

## 6. Known Gaps and Roadmap

Stating these openly is part of owning the project.

1. **Order confirmation loop isn't wired yet.** order-service publishes events but has no Kafka consumer, so `inventory.updated` doesn't move an order to `CONFIRMED`, and `order.cancel.requested` doesn't cancel it. Today the SLA timer cancels unconfirmed orders after 15 minutes. **Next:** add a committable consumer in order-service that sends `ConfirmOrder` / `CancelOrder` to `OrderSupervisor`.
2. **Dual write in order-service.** The journal persist, the read-model write, and the Kafka publish are separate steps, so a crash between them can drop an event. **Next:** a Pekko Projection over the tagged journal (`"order"` tag already exists), or a transactional outbox.
3. **Inventory hardening** (tracked in `inventory-service/DESIGN_PROBLEMS.md`): the reserve and the reservation insert should be one transaction; commit should deduct `quantity`; the reservation needs a TTL; the cache must be invalidated on release; inventory needs a real DLQ and deep health checks. The idempotency constraint and indexes have already landed (V2 migration).
4. **Single-node actors.** `OrderSupervisor` keeps per-order actors in one JVM. With more than 1 replica, two pods can hold actors for the same `orderId`. **Next:** Pekko Cluster Sharding.
5. **Security:** inventory endpoints rely only on the gateway; there is no Kafka SASL/TLS or Redis AUTH yet, and the dev defaults (`changeme`) need to move to Secrets or Vault.
6. **Schema registry:** events are plain JSON today. Avro or Protobuf with a registry would enforce compatibility at publish time.

---

## 7. Q&A - Questions You Will Be Asked

### Architecture and design

**Q1. Why microservices instead of a monolith?**
The domains change and scale independently. Inventory is write-heavy and spikes with orders. Notification depends on slow external providers. Orders need a strong audit trail. Separate services let each one pick the right model (event sourcing, streaming, actors), scale on its own HPA, and fail in isolation: an SMTP outage never blocks order placement.

**Q2. Why a polyglot stack (Scala and Java)?**
Scala with Pekko fits event sourcing and stream processing best (typed actors, `EventSourcedBehavior`, backpressured streams). Java with Spring Boot fits the gateway (Spring Cloud Gateway) and the integration-heavy notification service (Spring Kafka retry topics, JPA, Mail). The cost is two build tools and cross-language contracts. The shared module and contract tests reduce that cost.

**Q3. Why Kafka rather than REST between services?**
Temporal decoupling. Order creation succeeds even when inventory or notification is down, and they catch up from the log. Kafka also gives replay, multiple independent consumer groups on the same event (inventory and notification both read `order.created`), and per-key ordering by partitioning on `orderId`.

**Q4. How do you keep per-order event ordering?**
Events are keyed by `orderId`, so all events for one order land on the same partition, and Kafka preserves order within a partition. Across orders, ordering doesn't matter.

**Q5. What is the saga here, and is it choreography or orchestration?**
Choreography. No central coordinator exists. Each service reacts to events. Order creation triggers reservation. Reservation failure triggers `order.cancel.requested` (the compensating action), which cancels the order and notifies the customer. Choreography fits a small number of steps. With more steps (payments, shipping), I would consider an orchestrator.

### Order service

**Q6. Why event sourcing for orders?**
Orders are a state machine where history matters: auditing, disputes, returns. Event sourcing stores every transition as an immutable fact, so the audit trail comes for free, state can be rebuilt, and new read models can be built later by replaying events.

**Q7. How does the actor rebuild state after a crash?**
Pekko Persistence loads the latest snapshot (taken every 20 events) and replays only the events after it through the pure `eventHandler`. Command handling resumes once recovery is done.

**Q8. What happens with two concurrent commands on the same order?**
An actor processes one message at a time, so commands for one order are serialized without locks. The second command is validated against the state the first one produced, for example "cannot cancel terminal order".

**Q9. How does the 15-minute auto-cancel work, and does it survive restarts?**
A Pekko timer sends `SlaTimeout` to the actor itself. If the order is still `PENDING`, the actor persists `OrderCancelled("SLA_TIMEOUT")`. Timers live in memory, so a restarted actor doesn't restore the timer by itself. A production fix is to restart the timer in the recovery-completed signal, using `createdAt` to compute the remaining time, or a scheduled sweeper over the read model.

**Q10. What is CQRS here?**
The write model is the event journal plus actor state, optimized for consistency per order. The read model is the `orders` table, optimized for queries like "all orders for a customer", which an actor-per-order model can't answer efficiently.

### Inventory service

**Q11. Why optimistic locking instead of `SELECT ... FOR UPDATE`?**
Contention is per product and usually low, and an optimistic update is a single atomic statement with no lock held across round-trips. The `WHERE quantity - reserved_qty >= :qty` clause makes the availability check and the update atomic, so overselling is impossible even when the version check passes. Under heavy contention on a hot product, I would add a pessimistic fallback or a per-product queue.

**Q12. What is backpressure and why does it matter here?**
Pekko Streams pulls from Kafka only as fast as downstream (DB, Redis) can process, with at most 4 in-flight futures (`mapAsync(4)`). A spike in orders becomes consumer lag instead of exhausting the DB connection pool.

**Q13. How do you avoid double reservation on Kafka redelivery?**
Offsets are committed only after successful processing (at-least-once). Duplicates are made harmless by `UNIQUE(order_id, product_id)` on reservations.

**Q14. How do you handle a poison message?**
Deserialization errors are logged and committed, so one bad message can't block the partition. Processing errors are not committed, and `RestartSource` retries with exponential backoff. A dedicated DLQ for inventory is on the roadmap.

**Q15. How is the Redis cache kept consistent?**
Cache-aside: read from Redis, fall back to Postgres on a miss and populate the cache, and delete the key on every write. A 300s TTL bounds staleness. Redis failures fall back to Postgres, so the cache never affects correctness. The authoritative availability check is always the SQL update.

### Notification service

**Q16. What delivery guarantee does the notification service provide?**
At-least-once from Kafka, made effectively exactly-once per (event, template, channel) through idempotency. The check-before-insert handles the normal case, and the unique partial index handles races between pods.

**Q17. Why a synchronous ask to the actors instead of fire-and-forget?**
With `tell`, the listener would ack the Kafka offset before knowing whether the email went out. A crash would then lose the notification. With `ask` and a 10s timeout, the offset is committed only after a durable outcome. A failure throws, rolls back the transaction, and triggers a retry.

**Q18. Walk me through a failing SMTP server.**
The first failures throw, and Spring Kafka retries with backoff of 1s, 2s, 4s. After 3 attempts, the message goes to `<topic>.DLT` and is persisted to `dead_letter_notifications`. Meanwhile the Resilience4j breaker opens at a 50% failure rate, so later calls fail fast instead of tying up threads. `notification.deadletter.count` rises and alerts. Once SMTP recovers, the breaker goes half-open then closed, and DLT rows can be replayed.

**Q19. Why store dead letters in a DB table as well as the DLT topic?**
A table is queryable (by order, by error), easy to replay selectively, and drives a Prometheus gauge for alerting. A topic alone is hard to inspect and replay one message at a time.

**Q20. How would you add a push notification channel?**
Add a `SendPush` record to the sealed `NotificationCommand`, a `PushNotificationActor` that replies with `DeliveryResult`, a case in `NotificationRouter`, and a call from the service. For a new vendor on an existing channel, implement `NotificationProvider` and wire it in `ProviderConfig`. The actors stay unchanged.

### Gateway, security, resilience

**Q21. How is authentication done?**
At the edge. The gateway validates RS256 JWTs with only the public key, which means it can't mint tokens. It forwards `X-User-Id` downstream. Services trust the gateway inside the cluster. Hardening would add mTLS or a NetworkPolicy so services are reachable only through the gateway.

**Q22. Why does the rate limiter fail open?**
Redis is a supporting dependency. Rejecting all traffic because the limiter's store is down would be a self-inflicted outage. The trade-off is a short window without limits, which is acceptable behind an Ingress and HPA.

**Q23. Explain your circuit breaker settings.**
A sliding window of 10 calls, open at 50% failures, 30s in open state, then 3 half-open trial calls, with a 5s call timeout. Notification gets 60% and 60s because it is non-critical and its provider issues last longer. While a breaker is open, clients get a fast 503 from the fallback instead of piling up timeouts.

**Q24. How do you trace a request across services?**
The gateway creates `X-Trace-Id`, which goes into logs and into every Kafka event's `traceId` field and header. Search logs by trace ID to see the gateway, order, inventory, and notification steps for one request. The next step is OpenTelemetry spans.

### Data, scale, operations

**Q25. How does the system scale?**
Services are stateless (except order actors) and scale horizontally with HPA. Kafka consumers scale up to the partition count of each topic. Inventory scales with its consumer group, and DB contention is handled by optimistic locking. For order-service, true horizontal scaling needs Cluster Sharding, so each order has exactly one actor in the cluster.

**Q26. What breaks first under 10x load?**
Probably Postgres connections and hot-product contention in inventory (optimistic lock retries), then Kafka consumer lag. Mitigations: KEDA autoscaling on consumer lag (already drafted), a per-service connection-pool budget, more partitions, and read replicas for query endpoints.

**Q27. How do you evolve an event schema without downtime?**
Add only optional fields, as was done for `customerEmail` and `customerPhone`. For breaking changes, bump `eventVersion` or create a V2 event, deploy consumers that handle both versions, then switch producers, then remove V1. Contract tests catch accidental breaks in CI.

**Q28. How do you test this system?**
Pure domain specs (`OrderSpec`, `OrderStatusSpec`, `InventoryItemSpec`, `ValueObjectsSpec`); Pekko TestKit for actors; Spring tests for the consumer (idempotency, ack, and DLT paths), the service, the controller, and the providers; contract tests over JSON fixtures; and gateway filter tests. CI runs Scala and Java suites in parallel. Gaps: Testcontainers integration tests and a concurrent-reservation stress test.

**Q29. What would you do differently if you started again?**
Use a transactional outbox (or projections) from day one so persisting state and publishing events are atomic. Use Cluster Sharding for order actors. Use a schema registry with Avro or Protobuf. Give inventory the same reliability toolkit as notification (DLQ, idempotency, metrics) from the start.

**Q30. What are you most proud of in this project?**
The notification service's reliability chain. Every failure mode (duplicates, provider outage, crash mid-delivery, poison message) has a defined, tested outcome, and nothing is acked until it is truly done.
