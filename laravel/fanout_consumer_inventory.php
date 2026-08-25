<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

// Declare the same fanout exchange (idempotent — safe to call multiple times)
$channel->exchange_declare('order.fanout', 'fanout', false, true, false);

// ─────────────────────────────────────────────────────────────
// CONCEPT: Queue binding
//
// Each service gets its OWN dedicated queue.
// queue_declare() with an explicit name gives us a named,
// durable queue that persists even when no consumer is connected.
//
// queue_bind($queueName, $exchangeName, $routingKey)
// - Tells RabbitMQ: "copy any message arriving at 'order.fanout'
//   into this queue too."
// - Routing key is ignored for fanout — we pass '' anyway.
// ─────────────────────────────────────────────────────────────
$channel->queue_declare('inventory.notifications', false, true, false, false);
$channel->queue_bind('inventory.notifications', 'order.fanout', '');

$channel->basic_qos(0, 1, false);

echo " [INVENTORY SERVICE] Waiting for order events...\n\n";

$callback = function ($msg) {
    $order = json_decode($msg->body, true);

    echo " [INVENTORY] ▶ New Order Received!\n";
    echo "             Order ID : {$order['id']}\n";
    echo "             Product  : {$order['product']} (qty: {$order['qty']})\n";
    echo "             Action   : Reserving stock for {$order['product']}...\n";
    sleep(1);
    echo "             ✓ Stock reserved successfully.\n\n";

    $msg->ack();
};

$channel->basic_consume('inventory.notifications', '', false, false, false, false, $callback);

try {
    $channel->consume();
} catch (\Throwable $e) {
    echo $e->getMessage();
}

$channel->close();
$connection->close();
