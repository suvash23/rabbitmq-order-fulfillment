<?php

namespace App\Console\Commands;

use App\Models\Order;
use Illuminate\Console\Command;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

/**
 * ConsumeInventoryOrders — Artisan Command
 *
 * Run with:
 *   php artisan rabbitmq:consume:inventory
 *
 * WHAT THIS COMMAND DOES
 * ──────────────────────
 * This is the "Inventory Service" — a long-running process that
 * subscribes to order events and simulates stock management.
 *
 * RABBITMQ CONCEPTS DEMONSTRATED
 * ───────────────────────────────
 * 1. Durable queues  — survive a broker restart; messages accumulate
 *    while this consumer is offline and are delivered on reconnect.
 *
 * 2. Queue binding   — `queue_bind()` tells the exchange "route any
 *    message whose routing key matches 'order.*' into this queue."
 *    Pattern 'order.*' matches order.placed, order.cancelled,
 *    order.updated — but NOT payment.failed or shipment.dispatched.
 *
 * 3. Prefetch / QoS  — `basic_qos(0, 1, false)` means the broker
 *    will not push a second message until this consumer has acked
 *    the current one. This is "fair dispatch" — identical to Phase 4
 *    but now in a Laravel Artisan command instead of a plain script.
 *
 * 4. Manual ack      — `$msg->ack()` tells RabbitMQ the message was
 *    successfully processed and can be removed.
 *    `$msg->nack(false, true)` (requeue=true) puts it back for retry.
 *
 * 5. DB feedback loop — consumers are not just passive listeners;
 *    they WRITE back to PostgreSQL. This closes the loop:
 *      API writes order (status=pending)  →  publishes event
 *      Consumer reads event               →  updates order status
 *
 * QUEUE STRATEGY
 * ──────────────
 * Each service gets its OWN durable queue bound to the exchange.
 * The Inventory Service binds 'inventory.orders'.
 * The Notification Service binds 'notification.orders'.
 * Both queues receive a copy of every 'order.*' message (topic fanout).
 * Each service processes its copy independently.
 */
class ConsumeInventoryOrders extends Command
{
    protected $signature = 'rabbitmq:consume:inventory';
    protected $description = 'Inventory Service: consume order.* events from shop.events and update stock + order status';

    private const EXCHANGE = 'shop.events';
    private const QUEUE = 'inventory.orders';
    private const BINDING_KEY = 'order.*';   // matches order.placed, order.cancelled, order.updated

    public function handle(): int
    {
        $this->info('');
        $this->info('╔══════════════════════════════════════════════════╗');
        $this->info('║  [INVENTORY SERVICE] Starting consumer...        ║');
        $this->info('╚══════════════════════════════════════════════════╝');
        $this->info('  Exchange  : ' . self::EXCHANGE);
        $this->info('  Queue     : ' . self::QUEUE);
        $this->info('  Pattern   : ' . self::BINDING_KEY);
        $this->info('  Press Ctrl+C to stop.');
        $this->info('');

        // ── Connect ───────────────────────────────────────────────
        $connection = new AMQPStreamConnection(
            config('rabbitmq.host', 'rabbitmq'),
            config('rabbitmq.port', 5672),
            config('rabbitmq.user', 'user'),
            config('rabbitmq.password', 'password'),
            config('rabbitmq.vhost', '/'),
        );
        $channel = $connection->channel();

        // ── Exchange (idempotent) ─────────────────────────────────
        $channel->exchange_declare(self::EXCHANGE, 'topic', false, true, false);

        // ── Queue Declaration ─────────────────────────────────────
        //
        // CONCEPT: Durable Queue
        //
        // durable=true  → the queue and its messages survive a broker restart.
        // exclusive=false → other connections may also access this queue.
        // auto_delete=false → the queue stays even when no consumer is connected.
        //   This is critical: orders published while this service is offline
        //   will accumulate and be delivered when we reconnect.
        //
        // queue_declare() is ALSO idempotent — safe to call every startup.
        //
        $channel->queue_declare(self::QUEUE, false, true, false, false);

        // ── Binding ───────────────────────────────────────────────
        //
        // CONCEPT: Queue Binding with a Topic Pattern
        //
        // queue_bind(queue, exchange, routing_key_pattern)
        //
        // 'order.*' uses the * wildcard — matches exactly ONE word.
        //   ✓ order.placed
        //   ✓ order.cancelled
        //   ✓ order.updated
        //   ✗ order.placed.urgent   (two words after 'order')
        //   ✗ payment.failed        (different prefix)
        //
        $channel->queue_bind(self::QUEUE, self::EXCHANGE, self::BINDING_KEY);

        // ── Prefetch (Fair Dispatch) ──────────────────────────────
        //
        // CONCEPT: basic_qos
        //
        // basic_qos(prefetch_size, prefetch_count, global)
        //   prefetch_count=1 → don't push more than 1 un-acked message
        //   at a time to this consumer.
        //
        // If you run TWO inventory service instances (e.g. for scaling),
        // RabbitMQ won't overload the slower one — it waits for the ack
        // before dispatching the next task, just like Phase 4.
        //
        $channel->basic_qos(0, 1, false);

        // ── Consumer Callback ─────────────────────────────────────
        $channel->basic_consume(
            self::QUEUE,
            '',     // consumer tag (auto-generated)
            false,  // no_local
            false,  // no_ack — WE manage acks manually
            false,  // exclusive
            false,  // no_wait
            function (AMQPMessage $msg) {
                $this->processMessage($msg);
            }
        );

        // ── Event Loop ────────────────────────────────────────────
        //
        // CONCEPT: Blocking Wait Loop
        //
        // $channel->consume() blocks and dispatches callbacks whenever
        // a message arrives. This is what makes the command "long-running".
        // Ctrl+C sends SIGINT → PHP cleans up → destructor closes connection.
        //
        try {
            while ($channel->is_consuming()) {
                $channel->wait();
            }
        } catch (\Throwable $e) {
            $this->error('Consumer interrupted: ' . $e->getMessage());
        } finally {
            $channel->close();
            $connection->close();
        }

        return self::SUCCESS;
    }

    // ─────────────────────────────────────────────────────────────
    // Message handler
    // ─────────────────────────────────────────────────────────────

    private function processMessage(AMQPMessage $msg): void
    {
        $routingKey = $msg->getRoutingKey();
        $payload = json_decode($msg->getBody(), true);
        $orderId = $payload['order_id'] ?? 'unknown';

        $this->line('');
        $this->line("  ▶ <fg=cyan>{$routingKey}</>");
        $this->line("    Order ID : <fg=yellow>{$orderId}</>");
        $this->line("    Product  : {$payload['product']} (qty: {$payload['quantity']})");

        try {
            match ($routingKey) {
                'order.placed' => $this->handleOrderPlaced($payload, $msg),
                'order.cancelled' => $this->handleOrderCancelled($payload, $msg),
                default => $this->handleUnknownEvent($routingKey, $payload, $msg),
            };
        } catch (\Throwable $e) {
            // ── NACK + Requeue ────────────────────────────────────
            //
            // CONCEPT: nack with requeue=true
            //
            // Something unexpected happened (DB timeout, network blip).
            // We NACK the message and tell RabbitMQ to put it back in the
            // queue. Another worker (or this one, after reconnect) will
            // retry it. This is the correct response to TRANSIENT errors.
            //
            // For PERMANENT errors (bad data), we should nack(requeue=false)
            // to discard — or, better yet, route to a DLX (Phase 10).
            //
            $this->error("    ✗ Error: {$e->getMessage()}");
            $this->warn('    ↩ NACK — message re-queued for retry.');
            $msg->nack(false, true); // requeue=true
        }
    }

    // ─────────────────────────────────────────────────────────────
    // order.placed
    // ─────────────────────────────────────────────────────────────

    private function handleOrderPlaced(array $payload, AMQPMessage $msg): void
    {
        $this->line('    Action   : <fg=green>Checking stock & reserving inventory...</>');

        // -- Simulate stock check (random transient failure 10% of time) --
        // This teaches nack+requeue without needing a real warehouse system.
        if (random_int(1, 10) === 1) {
            throw new \RuntimeException('Stock service temporarily unavailable (simulated)');
        }

        // -- Look up the order in PostgreSQL and update status -----------
        $order = Order::find($payload['order_id']);

        if ($order) {
            $order->update(['status' => 'processing']);
            $this->line("    DB       : status → <fg=green>processing</>");
        } else {
            // Order not found — could be a timing issue. Log and ack anyway
            // (the event is valid; the controller guaranteed DB-first ordering,
            // but in theory a very slow DB commit could cause this window).
            $this->warn("    DB       : order not found in DB (may have been rolled back)");
        }

        $this->line("    Stock    : <fg=green>✓ Reserved successfully.</>");

        // ── ACK ───────────────────────────────────────────────────
        //
        // CONCEPT: basic_ack
        //
        // We call ack() AFTER all processing is done and the DB is updated.
        // If we acked BEFORE the DB update and the update failed, we'd have
        // silently lost the event. Ack last = at-least-once delivery guarantee.
        //
        $msg->ack();
        $this->line('    <fg=green>✓ ACK — message acknowledged.</>');
    }

    // ─────────────────────────────────────────────────────────────
    // order.cancelled
    // ─────────────────────────────────────────────────────────────

    private function handleOrderCancelled(array $payload, AMQPMessage $msg): void
    {
        $this->line('    Action   : <fg=yellow>Releasing reserved stock...</>');

        $order = Order::find($payload['order_id']);
        if ($order) {
            $order->update(['status' => 'cancelled']);
            $this->line("    DB       : status → <fg=yellow>cancelled</>");
        }

        $this->line("    Stock    : <fg=yellow>✓ Stock released.</>");
        $msg->ack();
        $this->line('    <fg=green>✓ ACK — message acknowledged.</>');
    }

    // ─────────────────────────────────────────────────────────────
    // Unknown routing key (e.g. order.updated — not yet handled)
    // ─────────────────────────────────────────────────────────────

    private function handleUnknownEvent(string $routingKey, array $payload, AMQPMessage $msg): void
    {
        $this->line("    Action   : <fg=gray>No handler for '{$routingKey}' — skipping.</>");
        $msg->ack(); // ack so it doesn't block the queue
    }
}
