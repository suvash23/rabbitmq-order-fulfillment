<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

$channel->exchange_declare('shop.events', 'topic', false, true, false);
$channel->queue_declare('payment.service.queue', false, true, false, false);

// ─────────────────────────────────────────────────────────────
// BINDING PATTERN: "payment.#"
//
// The # wildcard matches ZERO OR MORE words after "payment."
//
// ✓ RECEIVES: "payment.failed"          (payment + 1 word)
// ✓ RECEIVES: "payment.refunded"        (payment + 1 word)  — future event
// ✓ RECEIVES: "payment.retry.pending"   (payment + 2 words) — future event
// ✗ MISSES:   "order.placed"            (doesn't start with "payment")
// ✗ MISSES:   "shipment.dispatched"     (doesn't start with "payment")
//
// Using # makes this consumer future-proof: any new event
// prefixed with "payment." is automatically received.
// ─────────────────────────────────────────────────────────────
$channel->queue_bind('payment.service.queue', 'shop.events', 'payment.#');

$channel->basic_qos(0, 1, false);

echo " [PAYMENT SERVICE] Binding: 'payment.#' on 'shop.events'\n";
echo " [PAYMENT SERVICE] Receives all payment events (current and future)\n\n";

$callback = function ($msg) {
    $routingKey = $msg->getRoutingKey();
    $data = json_decode($msg->body, true);
    echo " [PAYMENT] routing_key='{$routingKey}'\n";
    echo "           Payload: " . json_encode($data) . "\n";
    echo "           → Notifying customer & triggering payment retry flow.\n\n";
    $msg->ack();
};

$channel->basic_consume('payment.service.queue', '', false, false, false, false, $callback);

try {
    $channel->consume();
} catch (\Throwable $e) {
    echo $e->getMessage();
}

$channel->close();
$connection->close();
