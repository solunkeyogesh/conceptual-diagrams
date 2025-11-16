# Event Sourcing & Saga Orchestration Architecture

## 1. Overview
### 1.1 Goal
We’re designing a **microservice-based order system** that needs:

- **Distributed consistency** across multiple services (Order, Payment, Inventory)
- **Auditability & history** of all business changes
- **Scalable reads** for dashboards and user queries
- **Reliable event delivery** without losing messages between DB and Kafka
To achieve this, we combine four patterns in **one architecture**:

1. **Saga** – coordinates distributed workflows & compensating actions
2. **CQRS** – separates command (write) and query (read) models
3. **Outbox** – solves DB + Kafka dual-write problem
4. **Event Sourcing** – stores state as an event stream, not just current snapshot
---

## 2. Domain & Services
### 2.1 Domain
Simplified e-commerce order flow:

- User places an order
- System:
    - Creates the order
    - Charges payment
    - Reserves inventory
    - Confirms or cancels the order based on success/failure

### 2.2 Microservices
1. **Order Service**
    - Handles `CreateOrder` , `CancelOrder` , `ConfirmOrder` 
    - Event-sourced aggregate for order lifecycle
    - Owns `order_event_store` , `order_outbox` , and `order_read_model` 

2. **Payment Service**
    - Handles `AuthorizePayment` , `RefundPayment` 
    - Reacts to order-related events via Saga orchestration

3. **Inventory Service**
    - Handles `ReserveStock` , `ReleaseStock` 
    - Reacts to order-related events via Saga orchestration

4. **Saga Orchestrator**
    - Drives the business flow:
        - Order → Payment → Inventory

    - Decides when to apply **compensations** (cancel/refund/release)

5. **API Gateway / Edge**
    - Exposes `/orders`  REST endpoints to clients (web/mobile)
    - Routes to `Order Command API`  and `Order Query API` 

6. **Kafka**
    - Central event bus (e.g. topic `order-events` )
    - Used by projections and inter-service communication

---

## 3. Patterns Used & Why
### 3.1 Saga – Why?
We need **distributed transactions** across Order, Payment, Inventory without 2PC.

- **Saga** breaks the global transaction into **local transactions** in each service.
- If any step fails:
    - We run **compensating actions** (e.g. refund payment, cancel order).

**Benefits:**

- No distributed locks
- Works across multiple databases and technologies
- Naturally fits microservices
---

### 3.2 CQRS – Why?
We have two very different needs:

- **Command side**: handle business rules and write events
- **Query side**: serve optimized read views (e.g. for UIs, dashboards)
**CQRS** separates:

- **Write model (command side)** – order aggregates, validations, event creation
- **Read model (query side)** – denormalized tables or views for fast reads
**Benefits:**

- Independent scaling for reads and writes
- Read models can be different per use case (API, analytics, etc.)
---

### 3.3 Outbox – Why?
Naïve approach:

```text
1. Save order in DB
2. Publish event to Kafka
```
If the process crashes between 1 and 2, we have **DB updated but no event** → inconsistent.

**Outbox pattern** solves this:

- In **one DB transaction**:
    - Save domain event to **Event Store**
    - Save outbound event record to **Outbox Table**

- A separate process (poller or CDC) reliably reads the Outbox and publishes to Kafka.
**Benefits:**

- No dual-write problem
- At-least-once delivery
- Events are never silently lost
---

### 3.4 Event Sourcing – Why?
Instead of only storing the **current order state**, we store every **state change**:

- `OrderCreated` 
- `PaymentAuthorized` 
- `StockReserved` 
- `OrderConfirmed` 
- `OrderCancelled`  …
**State = replay(events)**

**Benefits:**

- Full audit trail
- Easy to reconstruct bugs/time-travel
- Multiple read models can be derived from the same event history
---

## 4. High-Level Architecture (Mental Model)
Flow (simplified):

1. **User → API Gateway → Order Command Service**
2. Command Service:
    - Validates command
    - Creates event(s) and saves them to **Event Store**
    - Writes entry to **Outbox Table** in same transaction

3. **Outbox Processor** reads Outbox, publishes events to **Kafka**.
4. **Saga Orchestrator** and other services consume from Kafka.
5. Saga commands Payment and Inventory services.
6. Projection services consume events and update **read models**.
7. User queries go to **Order Query Service** which reads from **read model DB**.
---

## 5. Detailed Flows
### 5.1 Command Flow (Create Order)
**Steps:**

1. `POST /orders`  hits API Gateway → `OrderCommandService` .
2. `OrderCommandService` :
    - Validates request (e.g. customerId, items).
    - Builds `OrderCreatedEvent` .

3. Inside a single local transaction:
    - Insert event into `order_event_store` .
    - Insert outbound row into `order_outbox` .

4. Return HTTP `202 Accepted`  (since downstream saga is async).
So the **write-side** doesn’t directly depend on Kafka being available at that moment.

---

### 5.2 Outbox → Kafka
Two implementation options:

1. **Polling Outbox:**
    - A Spring Boot scheduled task queries `order_outbox`  (status = NEW).
    - Publishes each event to Kafka.
    - Marks row as SENT or moves to RETRY.

2. **CDC / Debezium:**
    - Debezium listens for changes on the Outbox table.
    - Streams changes to Kafka directly.
    - No polling code in your service.

In both cases, Kafka ends up with a domain event like `OrderCreated`.

---

### 5.3 Saga Orchestration Flow
Consider a **happy path**:

1. `OrderCreated`  written to Event Store and emitted to Kafka.
2. Saga Orchestrator consumes `OrderCreated` :
    - Issues command to **Payment Service**: `AuthorizePayment` .

3. Payment Service:
    - If success → emits `PaymentAuthorized` .
    - If failure → emits `PaymentFailed` .

4. Saga Orchestrator consumes `PaymentAuthorized` :
    - Issues command to **Inventory Service**: `ReserveStock` .

5. Inventory Service:
    - If success → emits `StockReserved` .
    - If failure → emits `StockReservationFailed` .

6. Saga Orchestrator consumes `StockReserved` :
    - Issues `ConfirmOrder`  to Order Service → `OrderConfirmed`  event.

### 5.3.1 Failure & Compensations
Example: Inventory fails.

- `StockReservationFailed`  event is emitted.
- Saga Orchestrator:
    - Issues `RefundPayment`  to Payment Service.
    - Issues `CancelOrder`  to Order Service.

Now the system is **eventually consistent**:

- No order is confirmed without stock
- Payments are refunded
- Orders are cancelled
---

### 5.4 Projections (CQRS Read Side)
Each service can maintain its own read models, but typical pattern:

- A **projection service** consumes events from Kafka (e.g. `order-events` , `payment-events` , `inventory-events` ).
- For each event, it updates **read model tables**:
Example `order_read_model` columns:

```text
order_id
customer_id
total_amount
status           (CREATED, PAID, RESERVED, CONFIRMED, CANCELLED)
created_at
updated_at
payment_status
inventory_status
```
- `OrderCreated`  → insert row with `status = CREATED` 
- `PaymentAuthorized`  → update `payment_status = SUCCESS` 
- `StockReserved`  → update `inventory_status = RESERVED` 
- `OrderConfirmed`  → update `status = CONFIRMED` 
- `OrderCancelled`  → update `status = CANCELLED` 
Read API simply does:

```sql
SELECT * FROM order_read_model WHERE order_id = :id;
```
---

### 5.5 Aggregate Rebuild (Event Sourcing)
To rebuild an aggregate, we:

1. Load all events for that aggregate ID from `order_event_store` .
```sql
SELECT * FROM order_event_store WHERE aggregate_id = :orderId ORDER BY version;
```
1. Instantiate an `OrderAggregate` .
2. Replay each event:
```java
for (Event e : events) {
    aggregate.apply(e);
}
```
The aggregate’s fields (`status`, `items`, `totalAmount`, etc.) derive entirely from **replayed events**, not from direct DB rows.

This is crucial for:

- Complex validations
- Debugging past states
- Introducing new projections without changing past events
---

## 6. Data Model Examples
### 6.1 `order_event_store` 
| Column | Type | Description |
| ----- | ----- | ----- |
| id | BIGINT PK | Auto ID |
| aggregate_id | VARCHAR | Order ID |
| type | VARCHAR | <p>Event type (e.g., </p><p>)</p> |
| payload | JSON | Serialized event data |
| version | BIGINT | Event sequence for that aggregate |
| created_at | TIMESTAMP | Event creation time |
---

### 6.2 `order_outbox` 
| Column | Type | Description |
| ----- | ----- | ----- |
| id | BIGINT PK | Auto ID |
| aggregate_id | VARCHAR | Order ID |
| event_type | VARCHAR | Domain event type |
| payload | JSON | Event payload for Kafka |
| status | VARCHAR | NEW / SENT / FAILED |
| created_at | TIMESTAMP | Time of insertion |
| last_error | VARCHAR | Error for debugging / retries |
---

### 6.3 `order_read_model` 
| Column | Type |
| ----- | ----- |
| order_id | VARCHAR PK |
| customer_id | VARCHAR |
| total_amount | DECIMAL |
| status | VARCHAR |
| payment_status | VARCHAR |
| inventory_status | VARCHAR |
| created_at | TIMESTAMP |
| updated_at | TIMESTAMP |
---

## 7. Spring Boot Implementation Notes
### 7.1 Project Layout (Order Service)
```text
order-service/
├── command/
│    ├── controller/   (REST controllers for commands)
│    ├── service/      (Command handlers)
│    ├── aggregate/    (OrderAggregate, apply methods)
│    └── eventstore/   (JPA entities & repositories)
├── outbox/
│    ├── entity/
│    ├── repository/
│    └── scheduler/    (poller or integration with Debezium)
├── saga/
│    └── orchestrator/ (or in separate ms)
├── kafka/
│    ├── producer/
│    └── consumer/
├── projection/
│    ├── listener/     (Kafka consumers)
│    └── readmodel/    (read entities + repos)
└── config/
     ├── KafkaConfig.java
     └── TransactionConfig.java
```
---

### 7.2 Transaction Boundaries
- Use `@Transactional`  on methods that:
    - Append to Event Store
    - Insert into Outbox

- Outbox processor (poller) typically uses **short transactions** per event.
Example:

```java
@Transactional
public void handleCreateOrder(CreateOrderCommand cmd) {
    OrderCreatedEvent event = map(cmd);

    // 1. Save event
    eventStoreRepository.save(toEventEntity(event));

    // 2. Save outbox
    outboxRepository.save(toOutboxEntity(event));

    // no direct Kafka publish here
}
```
---

### 7.3 Kafka Considerations
- Use **keys** (e.g. `orderId` ) so events for same aggregate go to the same partition.
- Enable **idempotent consumers**:
    - E.g. store `event_id`  in projection tables and ignore duplicates.

- Use JSON/Avro for event serialization.
- Consider Schema Registry for evolvable events (optional but recommended).
---

### 7.4 Idempotency & Retries
- **Outbox → Kafka**: safe to retry send.
- **Projection consumers**:
    - Use an `event_id`  and ignore duplicate apply if the event was already processed.

- **Saga Orchestrator**:
    - Keep a Saga state machine (in DB) with current step and last processed event.
    - Make Saga transitions idempotent.

---

## 8. End-to-End Scenario (Narrative)
Let’s walk one request with all patterns involved.

1. User sends `POST /orders`  with items and payment details.
2. Order Command API:
    - Validates data
    - Creates `OrderCreatedEvent` 
    - Saves event in `order_event_store` 
    - Inserts into `order_outbox` 

3. Outbox Processor:
    - Reads `order_outbox` 
    - Publishes `OrderCreated`  to Kafka topic `order-events` 

4. Saga Orchestrator consumes `OrderCreated` :
    - Creates Saga instance (OrderSaga#1)
    - Sends command to Payment Service

5. Payment Service:
    - Processes payment
    - Emits `PaymentAuthorized`  (via its own event store and outbox)

6. Saga Orchestrator processes `PaymentAuthorized` :
    - Sends command to Inventory Service

7. Inventory Service:
    - Reserves stock
    - Emits `StockReserved` 

8. Saga Orchestrator processes `StockReserved` :
    - Sends `ConfirmOrder`  to Order Service

9. Order Service:
    - Appends `OrderConfirmed`  event

10. Projection services:
    - Consume all these events and update `order_read_model` .

11. User calls `GET /orders/{id}` :
    - Query API returns denormalized state from `order_read_model` .

Everything is:

- Event-driven
- Eventually consistent
- Fully auditable
- Safe from dual-write issues.


