<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

$channel->exchange_declare('shop.events', 'topic', false, true, false);
$channel->queue_declare('order.service.queue', false, true, false, false);

// ─────────────────────────────────────────────────────────────
// BINDING PATTERN: "order.*"
//
// The * wildcard matches exactly ONE word after "order."
//
// ✓ RECEIVES: "order.placed"      (order + 1 word)
// ✓ RECEIVES: "order.cancelled"   (order + 1 word)
// ✓ RECEIVES: "order.updated"     (order + 1 word)
// ✗ MISSES:   "payment.failed"    (doesn't start with "order")
// ✗ MISSES:   "shipment.dispatched" (doesn't start with "order")
// ✗ MISSES:   "order.placed.urgent" (order + 2 words — * only matches 1)
// ─────────────────────────────────────────────────────────────
$channel->queue_bind('order.service.queue', 'shop.events', 'order.*');

$channel->basic_qos(0, 1, false);

echo " [ORDER SERVICE] Binding: 'order.*' on 'shop.events'\n";
echo " [ORDER SERVICE] Receives all direct order events (placed, cancelled, updated)\n\n";

$callback = function ($msg) {
    $routingKey = $msg->getRoutingKey();
    $data = json_decode($msg->body, true);
    echo " [ORDER] routing_key='{$routingKey}'\n";
    echo "         Payload: " . json_encode($data) . "\n";

    match (true) {
        str_ends_with($routingKey, '.placed') => print ("         → Creating order record in DB.\n"),
        str_ends_with($routingKey, '.cancelled') => print ("         → Marking order as cancelled.\n"),
        str_ends_with($routingKey, '.updated') => print ("         → Applying order update.\n"),
        default => print ("         → Handling order event.\n"),
    };
    echo "\n";
    $msg->ack();
};

$channel->basic_consume('order.service.queue', '', false, false, false, false, $callback);

try {
    $channel->consume();
} catch (\Throwable $e) {
    echo $e->getMessage();
}

$channel->close();
$connection->close();
