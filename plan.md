# RabbitMQ Order Fulfillment System — Learning Plan

> **Stack:** Laravel 13 · PHP 8.3+ · RabbitMQ 3 (Management) · PostgreSQL 16 · Docker Compose
> **Primary goal:** Learn RabbitMQ concepts deeply through incremental, phase-by-phase implementation.
> **Rule:** Do not move to the next phase until explicitly ready.

---

## How Each Phase Is Structured

Every phase follows this format:
1. **RabbitMQ concepts you will learn** — what, why, internals
2. **Implementation** — files created/modified
3. **Commands to run**
4. **How to test it**
5. **Expected output**

---

## Progress Tracker

- [x] **Phase 1** — Project architecture & Docker environment
- [x] **Phase 2** — Start RabbitMQ & PostgreSQL, explore the Management UI
- [x] **Phase 3** — The Basics: Default Exchange and Simple Queues (Standalone PHP)
- [x] **Phase 4** — Worker Queues & Fair Dispatch (Prefetch Count)
- [x] **Phase 5** — Message Acknowledgements (ack, nack, reject)
- [x] **Phase 6** — Fanout Exchanges (Broadcast to Multiple Services)
- [ ] **Phase 7** — Topic Exchanges (Pattern Matching & Routing Keys) ← **YOU ARE HERE**
- [ ] **Phase 8** — Integrating with Laravel Web API
- [ ] **Phase 9** — Building the Notification and Inventory Consumers
- [ ] **Phase 10** — Dead Letter Exchanges (DLX) & Retry Mechanisms
- [ ] **Phase 11** — Final verification & Cleanup

---

## Phase 1 — Project Architecture & Docker Environment

### RabbitMQ concepts you learned

| Concept | What it is |
|---|---|
| **Message Broker** | A server that receives messages from producers and routes them to consumers. |
| **RabbitMQ Management UI**| A built-in web dashboard (port 15672) to monitor queues, exchanges, and consumers in real-time. Extremely visually helpful for debugging routing rules. |
| **AMQP 0-9-1** | The Advanced Message Queuing Protocol that RabbitMQ uses. We expose port 5672 for clients to connect using this protocol. |

### Architecture Goal
```
POST /api/orders
        │
        │  Laravel API (port 8000)
        │  publishes Order Placed event
        ▼
      RabbitMQ (port 5672)
      Management UI (port 15672)
        │
        ├── Topic Exchange: 'shop.events'
        │
        ├── Queue: 'inventory.events'  <-- Reserved for Inventory Service
        └── Queue: 'shipping.events'   <-- Reserved for Shipping Service
```

### Next Steps to Complete Phase 1:
We have successfully set up the `docker-compose.yml` and the Docker environment. Phase 1 is complete!

---

## Phase 2 — Start RabbitMQ & PostgreSQL, explore the Management UI

### RabbitMQ concepts you will learn

| Concept | What it is |
|---|---|
| **Virtual Hosts (vhosts)** | Logical groupings and separation of resources (exchanges, queues, bindings, etc.) within a single RabbitMQ instance. |
| **Exchanges & Queues**| We will explore the default exchange and how queues look before sending any messages. |
| **Connections & Channels** | A physical TCP connection (Connection) vs. A virtual connection inside it (Channel) for lightweight resource management. |

### Implementation
- `docker-compose.yml` (already created)
- Access RabbitMQ Management UI at `http://localhost:15672`

### Commands to run
```bash
# Start the containers in detached mode
docker compose up -d

# Check the status of the containers
docker ps
```

### How to test it
1. Run `docker compose up -d`.
2. Open `http://localhost:15672` in a browser.
3. Login using `user` / `password`.
4. Verify you can see the Overview, Connections, Channels, Exchanges, and Queues tabs.

### Expected output
- The docker containers should be in a "Up" state (healthy).
- Logging into the web UI works.

---

## Phase 3 — The Basics: Default Exchange and Simple Queues (Standalone PHP)

### RabbitMQ concepts you will learn

| Concept | What it is |
|---|---|
| **Default Exchange** | A pre-declared direct exchange (`""` empty string). Every queue is automatically bound to it with a routing key equal to the queue name. |
| **Queues** | Buffers that store messages. |
| **Publishing & Consuming** | How to send messages (publish) and how to receive messages (consume/subscribe) using `php-amqplib`. |

### Implementation
We will build a simple producer and consumer as raw PHP scripts inside the `laravel` folder just to understand the barebones connection structure without any framework wrappers. 
- `laravel/producer.php`
- `laravel/consumer.php`

### Commands to run
```bash
# In one terminal, start the consumer (it will wait for messages)
docker exec -it rabbitmq-laravel-app php /var/www/html/consumer.php

# In another terminal, run the producer to send a message
docker exec -it rabbitmq-laravel-app php /var/www/html/producer.php
```

### How to test it
1. We will write `producer.php` to push a basic "Hello World!" message to a queue named `test_queue`. 
2. We will write `consumer.php` to start listening to `test_queue` and print out any received messages.
3. Observe the message being pushed and processed via the command line output.
4. (Optional) Check the RabbitMQ Management UI while the consumer is running to see the queue dynamically created and active.

### Expected output
- Consumer script keeps running and displays: `[*] Waiting for messages. To exit press CTRL+C`
- When the producer is run, the consumer prints: `[x] Received 'Hello World!'`

---

## Phase 4 — Worker Queues & Fair Dispatch (Prefetch Count)

### RabbitMQ concepts you will learn

| Concept | What it is |
|---|---|
| **Durable Queues** | Queues that survive a broker restart (`durable: true`). Without this, the queue and all its messages vanish if RabbitMQ restarts. |
| **Persistent Messages** | Messages written to disk (`delivery_mode: 2`). Requires a durable queue; together they give you crash-safe messaging. |
| **Manual Acknowledgement** | A worker sends `basic_ack` only *after* it finishes processing. If it crashes mid-task, RabbitMQ re-queues the message automatically — no data loss. |
| **Prefetch Count (QoS)** | `basic_qos(prefetch_count: 1)` — the broker won't hand a worker more than 1 un-acked message at a time. This is **fair dispatch**: fast workers pick up more tasks; slow workers aren't overloaded. |
| **Round-robin vs Fair Dispatch** | Without QoS, RabbitMQ pre-dispatches equally — Worker 1 gets tasks 1,3,5… Worker 2 gets 2,4,6… regardless of speed. *With* QoS=1, the next free worker always gets the next task. |

### Implementation
- `laravel/worker.php` — durable consumer with `prefetch_count=1` and manual ack
- `laravel/task_producer.php` — sends 9 tasks with varying "weight" (dots = seconds to sleep)

### How to test it

**Step 1 — Open 3 terminals from the project root.**

**Terminal 1 (Worker A — will be the FAST worker):**
```bash
php laravel/worker.php
```

**Terminal 2 (Worker B — will be the SLOW worker):**
```bash
php laravel/worker.php
```

**Terminal 3 — Send all tasks:**
```bash
php laravel/task_producer.php
```

**Step 2 — Observe fair dispatch in action.**
- Tasks with 1 dot (1s) are fast → Worker A will pick up more of them.
- Tasks with 3 dots (3s) are slow → whichever worker gets them will be busy longer.
- With `prefetch=1`, RabbitMQ only assigns a new task when a worker has acked its current one.

### Expected output
```
# Worker A (fast — picks up most tasks):
[*] Worker waiting for tasks...
[>] Received: 'Task 1.'
[✓] Done processing: 'Task 1.' (1s)
[>] Received: 'Task 2.'
...

# Worker B (may get a slow task):
[*] Worker waiting for tasks...
[>] Received: 'Task 3...'
[✓] Done processing: 'Task 3...' (3s)
...
```
Notice that Worker A completes more tasks total — that's fair dispatch working correctly.

---

## Phase 5 — Message Acknowledgements (ack, nack, reject)

### RabbitMQ concepts you will learn

| Concept | Method | When to use |
|---|---|---|
| **ack** | `$msg->ack()` | Successfully processed — remove from queue permanently. |
| **nack + requeue** | `$msg->nack(false, true)` | Transient failure (timeout, blip) — put back for retry. |
| **nack + drop** | `$msg->nack(false, false)` | Permanent failure (bad data) — discard (or route to DLX). |
| **reject** | `$msg->reject(false)` | Same as nack+drop but for a single message; semantically explicit. |
| **nack $multiple** | `$msg->nack(true, ...)` | Batch-nack: reject all unacked messages up to this delivery tag at once. |

**Key insight:** With `auto_ack=true` (Phase 3's consumer), RabbitMQ removes a message the moment it's *delivered* — not when it's *processed*. If your worker crashes after receiving but before finishing, the message is gone forever. Manual ack is essential for reliability.

### Implementation
- `laravel/ack_producer.php` — sends 6 messages with prefixed types (GOOD, NACK_REQUEUE, NACK_DROP, REJECT)
- `laravel/ack_consumer.php` — handles each prefix with the correct ack strategy

### Commands to run
```bash
# Terminal 1 — start the consumer
php laravel/ack_consumer.php

# Terminal 2 — send all 6 test messages
php laravel/ack_producer.php
```

### Expected output
```
[>] Attempt #1 — Received: 'GOOD:Order #101 processed'
[✓] ACK   — Message processed and removed from queue.

[>] Attempt #1 — Received: 'NACK_REQUEUE:Order #102 — transient DB error, please retry'
[↩] NACK  — Transient error. Message re-queued (will retry once).

[>] Attempt #1 — Received: 'GOOD:Order #103 processed'
[✓] ACK   — Message processed and removed from queue.

[>] Attempt #1 — Received: 'NACK_DROP:Order #104 — permanently malformed, drop it'
[✗] NACK  — Permanently bad message. Discarded (not re-queued).

[>] Attempt #1 — Received: 'REJECT:Order #105 — invalid payload, rejected'
[✗] REJECT — Message explicitly rejected. Discarded (not re-queued).

[>] Attempt #1 — Received: 'GOOD:Order #106 processed'
[✓] ACK   — Message processed and removed from queue.

[>] Attempt #2 — Received: 'NACK_REQUEUE:Order #102 — transient DB error, please retry'
[✓] ACK   — Retry succeeded! Message acknowledged.
```
Notice Order #102 appears **twice** (attempts 1 and 2) — the requeue rescued it!

---

## Phase 6 — Fanout Exchanges (Broadcast to Multiple Services)

### RabbitMQ concepts you will learn

| Concept | What it is |
|---|---|
| **Exchange** | A routing agent. Producers send to exchanges, never directly to queues. The exchange decides how to route messages. |
| **Fanout Exchange** | Broadcasts every incoming message to **all** bound queues. The routing key is completely ignored. |
| **Binding** | A link between an exchange and a queue. `queue_bind()` tells RabbitMQ "copy messages from this exchange into this queue." |
| **Per-service queues** | Unlike Phase 4 (multiple workers sharing 1 queue → each message processed once), here each service has its own queue → each message processed by **every** service. |

**Key contrast with Phase 4 (Worker Queues):**
- Phase 4: `[Producer] → [Queue] → Worker A OR Worker B` — load balanced, once only
- Phase 6: `[Producer] → [Fanout Exchange] → [Queue A] → Inventory Service`
  &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;`→ [Queue B] → Shipping Service`

### Implementation
- `laravel/fanout_producer.php` — publishes 3 orders to the `order.fanout` exchange
- `laravel/fanout_consumer_inventory.php` — Inventory Service: binds `inventory.notifications` queue
- `laravel/fanout_consumer_shipping.php` — Shipping Service: binds `shipping.notifications` queue

### Commands to run
```bash
# Terminal 1 — Inventory Service
php laravel/fanout_consumer_inventory.php

# Terminal 2 — Shipping Service
php laravel/fanout_consumer_shipping.php

# Terminal 3 — Publish 3 orders
php laravel/fanout_producer.php
```

### How to test it
1. Start both consumers before publishing.
2. Publish 3 orders — watch **both** terminals receive **all 3** orders simultaneously.
3. Try stopping one consumer before publishing — its queue still accumulates messages.
   Then restart it and watch it process the backlog (queue durability in action).

### Expected output
```
# Inventory Service terminal:
[INVENTORY] ▶ New Order Received!
            Order ID : ORD-001
            Product  : Laptop (qty: 1)
            Action   : Reserving stock for Laptop...
            ✓ Stock reserved successfully.

# Shipping Service terminal (same message, same time):
[SHIPPING]  ▶ New Order Received!
            Order ID : ORD-001
            Product  : Laptop
            Action   : Preparing shipment label...
            ✓ Shipment scheduled. Label printed.
```
Both services process every order — the producer only published **once**.

---

## Phase 7 — Topic Exchanges (Pattern Matching & Routing Keys)

### RabbitMQ concepts you will learn

| Concept | What it is |
|---|---|
| **Topic Exchange** | Routes messages based on a routing key that matches a **pattern** using wildcards. |
| **Routing Key format** | Dot-separated words: `order.placed`, `payment.failed`, `shipment.dispatched` |
| **`*` wildcard** | Matches exactly **one** word. `order.*` matches `order.placed` but NOT `order.placed.urgent` |
| **`#` wildcard** | Matches **zero or more** words. `order.#` matches `order.placed`, `order.placed.urgent`, `order.x.y.z` |
| **Selective fanout** | Different services subscribe to different patterns — each only gets what it needs |

**The 3 binding patterns in this phase:**

| Consumer | Pattern | Receives |
|---|---|---|
| Order Service | `order.*` | `order.placed`, `order.cancelled`, `order.updated` (not shipment, not payment) |
| Payment Service | `payment.#` | `payment.failed` and any future `payment.*.*` events |
| Audit Service | `#` | **Everything** — catch-all observer |

**Fanout vs Topic:**
- Fanout: broadcast to ALL queues, no routing key control
- Topic: each queue subscribes to a **pattern** — precise, flexible, future-proof

### Implementation
- `laravel/topic_producer.php` — publishes 5 events with different routing keys to `shop.events`
- `laravel/topic_consumer_orders.php` — binds `order.*` → receives 3 of 5 events
- `laravel/topic_consumer_payments.php` — binds `payment.#` → receives 1 of 5 events
- `laravel/topic_consumer_audit.php` — binds `#` → receives all 5 events

### Commands to run
```bash
# Terminal 1 — Order Service
php laravel/topic_consumer_orders.php

# Terminal 2 — Payment Service
php laravel/topic_consumer_payments.php

# Terminal 3 — Audit Service (catch-all)
php laravel/topic_consumer_audit.php

# Terminal 4 — Publish 5 events
php laravel/topic_producer.php
```

### Expected message routing
| Routing Key | Order Service (`order.*`) | Payment Service (`payment.#`) | Audit Service (`#`) |
|---|---|---|---|
| `order.placed` | ✓ | ✗ | ✓ |
| `order.cancelled` | ✓ | ✗ | ✓ |
| `payment.failed` | ✗ | ✓ | ✓ |
| `order.updated` | ✓ | ✗ | ✓ |
| `shipment.dispatched` | ✗ | ✗ | ✓ |

**Count:** Order=3, Payment=1, Audit=5
