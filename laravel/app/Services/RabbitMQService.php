<?php

namespace App\Services;

use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

/**
 * RabbitMQService
 *
 * A Laravel service class that wraps php-amqplib.
 * Encapsulates all AMQP connection/channel management and provides
 * a simple publish() interface for the rest of the application.
 *
 * WHY a Service class?
 * - Connection setup is boilerplate — centralise it in one place.
 * - Controllers stay thin: they validate input and call the service.
 * - Easy to swap the transport (e.g. switch to a mock in tests).
 *
 * LIFECYCLE
 * - The connection is opened lazily on the first publish() call.
 * - The destructor closes the channel and connection cleanly so
 *   that the broker-side "Consumer cancelled" / "Connection closed"
 *   messages don't appear in the management UI.
 */
class RabbitMQService
{
    private ?AMQPStreamConnection $connection = null;
    private mixed $channel = null;

    /**
     * The topic exchange all order events are published to.
     * Declared durable=true so it survives a broker restart.
     */
    private const EXCHANGE = 'shop.events';

    // ─────────────────────────────────────────────────────────────
    // Connection helpers
    // ─────────────────────────────────────────────────────────────

    /**
     * Open (or reuse) the AMQP connection + channel.
     * Reads credentials from .env via Laravel's config() / env() helpers.
     */
    private function connect(): void
    {
        if ($this->connection && $this->connection->isConnected()) {
            return; // already open
        }

        // Credentials from .env  →  config/rabbitmq.php
        $host = config('rabbitmq.host', 'rabbitmq');
        $port = config('rabbitmq.port', 5672);
        $user = config('rabbitmq.user', 'user');
        $password = config('rabbitmq.password', 'password');
        $vhost = config('rabbitmq.vhost', '/');

        $this->connection = new AMQPStreamConnection($host, $port, $user, $password, $vhost);
        $this->channel = $this->connection->channel();

        // ─────────────────────────────────────────────────────────
        // CONCEPT: Exchange Declaration (idempotent)
        //
        // exchange_declare() is idempotent: safe to call every time.
        // If 'shop.events' already exists with the same parameters,
        // RabbitMQ simply checks that nothing conflicts and moves on.
        // If it doesn't exist yet, RabbitMQ creates it here.
        //
        // Parameters:
        //   name    → 'shop.events'
        //   type    → 'topic'   (pattern-based routing)
        //   passive → false     (create if not present)
        //   durable → true      (survive broker restart)
        //   auto_delete → false (keep even when no consumer binds)
        // ─────────────────────────────────────────────────────────
        $this->channel->exchange_declare(self::EXCHANGE, 'topic', false, true, false);
    }

    // ─────────────────────────────────────────────────────────────
    // Public API
    // ─────────────────────────────────────────────────────────────

    /**
     * Publish a message to the shop.events topic exchange.
     *
     * @param  string  $routingKey  Dot-separated key, e.g. "order.placed"
     * @param  array   $payload     Associative array; will be JSON-encoded
     */
    public function publish(string $routingKey, array $payload): void
    {
        $this->connect();

        // ─────────────────────────────────────────────────────────
        // CONCEPT: Persistent Messages
        //
        // DELIVERY_MODE_PERSISTENT (2) tells RabbitMQ to write the
        // message to disk before acknowledging the publish.
        // Combined with a durable exchange and durable queues on the
        // consumer side, this gives crash-safe end-to-end delivery.
        //
        // DELIVERY_MODE_NON_PERSISTENT (1) — faster but lost on crash.
        // ─────────────────────────────────────────────────────────
        $msg = new AMQPMessage(
            json_encode($payload),
            [
                'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
                'content_type' => 'application/json',
            ]
        );

        // basic_publish(message, exchange, routing_key)
        // The exchange routes it to bound queues whose binding pattern
        // matches $routingKey.
        $this->channel->basic_publish($msg, self::EXCHANGE, $routingKey);
    }

    // ─────────────────────────────────────────────────────────────
    // Cleanup
    // ─────────────────────────────────────────────────────────────

    public function __destruct()
    {
        try {
            $this->channel?->close();
            $this->connection?->close();
        } catch (\Exception) {
            // Silently ignore errors during shutdown.
        }
    }
}
