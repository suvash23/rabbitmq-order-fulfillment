<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

$channel->exchange_declare('shop.events', 'topic', false, true, false);
$channel->queue_declare('audit.service.queue', false, true, false, false);

// ─────────────────────────────────────────────────────────────
// BINDING PATTERN: "#"
//
// A single # with no prefix matches ANY routing key:
//
// ✓ RECEIVES: "order.placed"
// ✓ RECEIVES: "order.cancelled"
// ✓ RECEIVES: "payment.failed"
// ✓ RECEIVES: "shipment.dispatched"
// ✓ RECEIVES: "order.updated"
// ✓ RECEIVES: literally any routing key ever published
//
// This makes the Audit Service a perfect catch-all observer.
// It sees everything but doesn't affect any other service.
//
// In a fanout exchange you'd GET everything automatically.
// The advantage of "#" on a topic exchange:
// you could later change to "order.# payment.#" to trim scope
// without recreating the exchange.
// ─────────────────────────────────────────────────────────────
$channel->queue_bind('audit.service.queue', 'shop.events', '#');

$channel->basic_qos(0, 1, false);

echo " [AUDIT SERVICE]   Binding: '#' on 'shop.events'\n";
echo " [AUDIT SERVICE]   Receives EVERY event — full audit trail\n\n";

$callback = function ($msg) {
    $routingKey = $msg->getRoutingKey();
    $data = json_decode($msg->body, true);
    $timestamp = date('H:i:s');

    echo " [AUDIT] {$timestamp} routing_key='{$routingKey}'\n";
    echo "         Payload: " . json_encode($data) . "\n";
    echo "         → Appended to audit log.\n\n";

    $msg->ack();
};

$channel->basic_consume('audit.service.queue', '', false, false, false, false, $callback);

try {
    $channel->consume();
} catch (\Throwable $e) {
    echo $e->getMessage();
}

$channel->close();
$connection->close();
