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
- [ ] **Phase 4** — Worker Queues & Fair Dispatch (Prefetch Count) ← **YOU ARE HERE**
- [ ] **Phase 5** — Message Acknowledgements (ack, nack, reject)
- [ ] **Phase 6** — Fanout Exchanges (Broadcast to Multiple Services)
- [ ] **Phase 7** — Topic Exchanges (Pattern Matching & Routing Keys)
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

