# RabbitMQ Order Fulfillment — Step-by-Step Testing Guide

This document is designed to take you through a hands-on technical walkthrough of the Event-Driven Architecture you just built. By running these steps, you will see how Laravel, PostgreSQL, and RabbitMQ interact in real-time.

---

## 1. Environment Preparation

Before we can test the system, we need to ensure the infrastructure (RabbitMQ and PostgreSQL) is up, and our Laravel database is prepared.

**Step 1: Start the Docker containers**
```bash
docker compose up -d
```
*(This starts the `rabbitmq-laravel-app`, `rabbitmq`, and `postgres` containers in the background).*

**Step 2: Run Database Migrations**
```bash
docker exec -it rabbitmq-laravel-app php artisan migrate
```
*(This ensures our `orders` table and its columns like `event_routed_at` and `notification_sent_at` exist in PostgreSQL).*

**Step 3: Start the Laravel API Server (Optional, but great for API testing)**
Leave this terminal open.
```bash
docker exec -it rabbitmq-laravel-app php artisan serve --host=0.0.0.0 --port=8000
```

---

## 2. Test Scenario 1: The Happy Path (Topic Fanout)

In this scenario, we will verify that a single API request successfully publishes an event that is safely consumed by multiple independent services.

### Technical Concepts to Observe:
- **Save-Before-Publish Pattern:** The API ensures the order is stored in PostgreSQL *before* the RabbitMQ message is dispatched.
- **Topic Binding:** We will see the same `order.placed` event routed to two entirely different queues (`inventory.orders` and `notification.orders`) simultaneously.
- **Microservices Setup:** Starting multiple consumers mimicking isolated codebases.

### The Test Steps:

1. **Start the Notification Service (Open a new terminal)**
   ```bash
   docker exec -it rabbitmq-laravel-app php artisan rabbitmq:consume:notifications
   ```
   *Notice it creates the `notification.orders` queue and binds to `shop.events`.*

2. **Start the Inventory Service (Open a new terminal)**
   ```bash
   docker exec -it rabbitmq-laravel-app php artisan rabbitmq:consume:inventory
   ```
   *Notice it creates the `inventory.orders` queue. Since it runs `prefetch=1`, it enforces fair-dispatch.*

3. **Publish an Order Event (Open a new terminal)**
   Send an HTTP POST request to your Laravel server:
   ```bash
   curl -s -X POST http://localhost:8000/api/orders \
     -H 'Content-Type: application/json' \
     -d '{"product": "Wireless Headphones", "quantity": 1, "total_price": 150.00}' | jq .
   ```

### What you should see:
- The `curl` command instantly returns a `201 Created` with an assigned UUID.
- Look at **both** the Notification and Inventory service terminals. You will see both immediately receive the event. 
- The Inventory service updates the state in the database, and the Notification service logs an email!

---

## 3. Test Scenario 2: Simulate Failure (Dead Letter Exchange)

Now we will test what happens when a service processes an event that it cannot handle (a "poison message"). 

### Technical Concepts to Observe:
- **Consumer Rejection (NACK):** What happens when a worker deliberately drops a message (`requeue=false`)?
- **DLX Configuration (`x-dead-letter-exchange`):** Observing how RabbitMQ automatically shifts the message into a holding queue.
- **DLQ Processor:** Inspecting the `x-death` headers. 

### The Test Steps:

1. **Start the DLQ Processor (Open a new terminal)**
   ```bash
   docker exec -it rabbitmq-laravel-app php artisan rabbitmq:process:dlq
   ```
   *This acts as your administrative worker waiting for failed messages in `dlq.payments`.*

2. **Start the Payment Service (Open a new terminal)**
   ```bash
   docker exec -it rabbitmq-laravel-app php artisan rabbitmq:consume:payments
   ```
   *This queue is configured with the `x-dead-letter-exchange` tied to `dlx.shop`.*

3. **Send a "Poison Message" (Open a new terminal)**
   We will fire a raw script that triggers a `payment.failed` event, but we'll deliberately avoid sending the required `payment_token`.
   ```bash
   docker exec -it rabbitmq-laravel-app php /var/www/html/topic_producer.php
   ```

### What you should see:
- The **Payment Service** will pick up the `payment.failed` message.
- It will attempt validation, crash, output a red `✗ NACK`, and reject the message.
- Immediately look at your **DLQ Processor** terminal! It will catch the message, display that the death reason was `rejected`, and identify the original queue it died in (`payment.orders`).

---

## 4. Deep Dive: Observing the Broker Under the Hood

The best way to understand RabbitMQ is visually. Let's inspect the setup.

1. Open your browser and navigate to `http://localhost:15672`
2. Log in with `user` / `password`.
3. **Go to the "Exchanges" Tab:**
   - Click on `shop.events`
   - Scroll down to **Bindings**. You will visually see how routes like `order.*` and `payment.#` map precisely to the queues we tested today!
4. **Go to the "Queues" Tab:**
   - Click on `dlq.payments` or `inventory.orders`.
   - You can see the graph of message rates and the number of consumers attached.

---

## 5. Teardown & Reset

When you are finished learning and testing, you can cleanly tear down the entire environment.

```bash
docker compose down -v
```
*(The `-v` tag destroys the volumes, giving you a fresh PostgreSQL & RabbitMQ install the next time you `up -d`).*

---

## 6. Interview Quick-Reference: Core RabbitMQ Concepts

When interviewing for backend or architecture roles, RabbitMQ and Event-Driven Architecture (EDA) are frequent topics. Use this system as a cheat sheet for standard interview questions:

### Q1. What are the different types of RabbitMQ Exchanges and when do you use them?
- **Direct Exchange:** Routes messages based on an *exact* routing key match. Use for 1:1 precise routing (e.g., `image.resize`).
- **Fanout Exchange:** Broadcasts messages to *every* bound queue, ignoring the routing key. Use for mass notifications.
- **Topic Exchange:** Routes messages based on wildcard patterns (`*` matches one word, `#` matches zero or more). Use for pub/sub architectures where services need subsets of data (e.g., `order.*` vs `payment.#`). *This is what we built!*
- **Headers Exchange:** Routes via message header attributes instead of the routing key string.

### Q2. How do you prevent out-of-memory errors if millions of messages are published suddenly?
By implementing **QoS / Prefetch Count**. Without a prefetch limit, RabbitMQ pushes messages to consumers as fast as possible. If a queue has 1M messages, an unlimited consumer will try to load them all into RAM and crash. Setting `$channel->basic_qos(0, 1, false)` ensures the broker sends exactly *one* message to the consumer, waiting for an acknowledgment (`ack`) before sending the next.

### Q3. What is a Dead Letter Exchange (DLX) and Dead Letter Queue (DLQ)?
A DLX is a standard exchange that safely catches messages that fail processing. Messages end up in a DLX if:
1. A consumer explicitly rejects them via `nack` or `reject` with `requeue=false` (e.g., malformed JSON payload).
2. The message expires due to a Time-To-Live (TTL) limit.
3. The queue exceeds its maximum length limit.
Binding a DLQ to this exchange allows developers/admins to inspect why the message failed (via the `x-death` header) without clogging up the main queue.

### Q4. How do you guarantee message delivery (reliability)?
Three key layers:
1. **Producer confirms:** The publisher waits for an ACK from the broker confirming the message is safely on disk.
2. **Durable Queues & Persistent Messages:** The queue is declared with `durable=true` and messages are sent with `delivery_mode=2`. This survives broker crashes.
3. **Manual Acknowledgement:** The consumer is configured with `no_ack=false` and manually calls `$msg->ack()` *only after* completely processing the task (like updating the DB). If the consumer crashes halfway, the broker re-queues the message.

### Q5. What is idempotency and why is it important in RabbitMQ?
RabbitMQ guarantees **at-least-once** delivery. This means if a consumer successfully processes a message (e.g., deducting $50) but crashes *before* sending the `ack`, RabbitMQ will re-deliver that same message. 
**Idempotency** is designing your consumer so that duplicate deliveries do not cause duplicate effects. You achieve this by:
- Including a unique UUID in the message payload.
- Checking a database or Redis (e.g., `has_processed_uuid(msg_id)`) before acting.

### Q6. How does RabbitMQ differ from Kafka?
- **RabbitMQ (Smart Broker, Dumb Consumer):** Push-based. The broker tracks which messages have been consumed and deletes them upon `ack`. Excellent for complex routing (exchanges, patterns, DLX) and task queues.
- **Kafka (Dumb Broker, Smart Consumer):** Pull-based. Messages are appended to a log and immutable. The consumer tracks its own "offset" (cursor). Excellent for massive throughput, event sourcing, and replaying historical data streams.
