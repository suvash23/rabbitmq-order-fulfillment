<?php

namespace App\Console\Commands;

use App\Models\Order;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\Log;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

/**
 * ConsumeNotificationOrders — Artisan Command
 *
 * Run with:
 *   php artisan rabbitmq:consume:notifications
 *
 * WHAT THIS COMMAND DOES
 * ──────────────────────
 * This is the "Notification Service" — it listens to the same
 * 'order.*' pattern as the Inventory Service but on its OWN queue.
 *
 * KEY CONCEPT REINFORCED HERE
 * ────────────────────────────
 * Two independent consumers, same exchange, same routing key PATTERN,
 * but DIFFERENT queues.
 *
 * 'shop.events' exchange delivers a SEPARATE COPY of each 'order.*'
 * message to BOTH queues simultaneously:
 *
 *   order.placed
 *        │
 *        ▼  (topic exchange routes to all matching bound queues)
 *   ┌────────────────┐    ┌──────────────────────┐
 *   │ inventory.orders│    │ notification.orders  │
 *   └────────────────┘    └──────────────────────┘
 *          │                        │
 *   [Inventory Service]     [Notification Service]
 *   updates DB status        logs notification
 *
 * This is the power of topic exchanges — each service subscribes
 * independently. Adding a new service (e.g. analytics.orders) is just
 * one queue_bind() call — zero changes to the producer or other consumers.
 *
 * NOTIFICATION STRATEGY
 * ──────────────────────
 * Real-world: send email / SMS via Mailgun, Twilio, etc.
 * Here: write a structured notification to Laravel Log (storage/logs/laravel.log)
 * so you can see formatted output without external dependencies.
 */
class ConsumeNotificationOrders extends Command
{
    protected $signature = 'rabbitmq:consume:notifications';
    protected $description = 'Notification Service: consume order.* events and send customer notifications';

    private const EXCHANGE = 'shop.events';
    private const QUEUE = 'notification.orders';
    private const BINDING_KEY = 'order.*';

    public function handle(): int
    {
        $this->info('');
        $this->info('╔══════════════════════════════════════════════════╗');
        $this->info('║  [NOTIFICATION SERVICE] Starting consumer...     ║');
        $this->info('╚══════════════════════════════════════════════════╝');
        $this->info('  Exchange  : ' . self::EXCHANGE);
        $this->info('  Queue     : ' . self::QUEUE);
        $this->info('  Pattern   : ' . self::BINDING_KEY);
        $this->info('  Logs      : storage/logs/laravel.log');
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
        // A DIFFERENT queue name from the Inventory Service.
        // This is what ensures each service gets its own copy of the message.
        // If both services shared ONE queue, only ONE of them would receive
        // each message (load-balanced, Phase 4 style). Separate queues = fan-out.
        $channel->queue_declare(self::QUEUE, false, true, false, false);

        // ── Binding ───────────────────────────────────────────────
        // Same exchange, same pattern as Inventory — but bound to THIS queue.
        $channel->queue_bind(self::QUEUE, self::EXCHANGE, self::BINDING_KEY);

        // ── Prefetch ──────────────────────────────────────────────
        $channel->basic_qos(0, 1, false);

        // ── Consumer Callback ─────────────────────────────────────
        $channel->basic_consume(
            self::QUEUE,
            '',
            false,
            false,  // no_ack = false → manual ack
            false,
            false,
            function (AMQPMessage $msg) {
                $this->processMessage($msg);
            }
        );

        // ── Event Loop ────────────────────────────────────────────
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
        $this->line("  ▶ <fg=magenta>{$routingKey}</>");
        $this->line("    Order ID : <fg=yellow>{$orderId}</>");

        match ($routingKey) {
            'order.placed' => $this->notifyOrderPlaced($payload, $msg),
            'order.cancelled' => $this->notifyOrderCancelled($payload, $msg),
            default => $this->ackUnknown($routingKey, $msg),
        };
    }

    // ─────────────────────────────────────────────────────────────
    // order.placed
    // ─────────────────────────────────────────────────────────────

    private function notifyOrderPlaced(array $payload, AMQPMessage $msg): void
    {
        $notification = [
            'to' => 'customer@example.com',   // real app: look up user by order_id
            'subject' => "Order Confirmed — #{$payload['order_id']}",
            'body' => sprintf(
                "Hi! Your order for %d× %s (total: $%.2f) has been confirmed and is being processed.",
                $payload['quantity'],
                $payload['product'],
                $payload['total_price'],
            ),
        ];

        // Write to Laravel log (real app: Mailgun, SES, Twilio, etc.)
        Log::channel('single')->info('[NOTIFICATION] order.placed email dispatched', $notification);

        $this->line("    To       : {$notification['to']}");
        $this->line("    Subject  : {$notification['subject']}");
        $this->line("    Body     : {$notification['body']}");
        $this->line('    Log      : <fg=cyan>✓ Written to storage/logs/laravel.log</>');

        // Stamp notification_sent_at on the order for pipeline audit
        $order = Order::find($payload['order_id']);
        if ($order) {
            $order->update(['notification_sent_at' => now()]);
            $this->line('    DB       : <fg=cyan>notification_sent_at → stamped</>');
        }

        // ── CONCEPT: Best-effort notifications ────────────────────
        //
        // Notifications are typically best-effort: if we fail to send
        // one email, we don't want to retry infinitely and block the queue.
        // So we ALWAYS ack, even if the log write hypothetically failed.
        //
        // Contrast with Inventory: missing a stock reservation is serious
        // → nack+requeue. Missing an email is less critical → always ack.
        // The right strategy depends on business requirements.
        //
        $msg->ack();
        $this->line('    <fg=green>✓ ACK — message acknowledged.</>');
    }

    // ─────────────────────────────────────────────────────────────
    // order.cancelled
    // ─────────────────────────────────────────────────────────────

    private function notifyOrderCancelled(array $payload, AMQPMessage $msg): void
    {
        $notification = [
            'to' => 'customer@example.com',
            'subject' => "Your order #{$payload['order_id']} has been cancelled",
            'body' => "We've cancelled your order as requested. Any charge has been refunded.",
        ];

        Log::channel('single')->info('[NOTIFICATION] order.cancelled email dispatched', $notification);

        $this->line("    To       : {$notification['to']}");
        $this->line("    Subject  : {$notification['subject']}");
        $this->line('    Log      : <fg=cyan>✓ Written to storage/logs/laravel.log</>');

        $msg->ack();
        $this->line('    <fg=green>✓ ACK — message acknowledged.</>');
    }

    // ─────────────────────────────────────────────────────────────
    // Unknown routing key
    // ─────────────────────────────────────────────────────────────

    private function ackUnknown(string $routingKey, AMQPMessage $msg): void
    {
        $this->line("    Action   : <fg=gray>No notification template for '{$routingKey}' — skipping.</>");
        $msg->ack();
    }
}
