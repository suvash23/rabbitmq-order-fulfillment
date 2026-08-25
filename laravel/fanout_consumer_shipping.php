<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

// Same fanout exchange — this service gets its own independent queue
$channel->exchange_declare('order.fanout', 'fanout', false, true, false);

// ─────────────────────────────────────────────────────────────
// CONCEPT: Independent queues per service
//
// 'shipping.notifications' is a completely separate queue from
// 'inventory.notifications'. Both are bound to the same exchange,
// so BOTH receive a copy of every order event.
//
// This is the power of fanout: the producer publishes ONCE,
// and N services each independently process every message at
// their own pace, with their own queue depth, their own ack state.
//
// Compare with Phase 4 (Worker Queues): multiple workers shared
// ONE queue, so each message was processed by only ONE worker.
// Here: each service has its OWN queue — every message is
// processed by EVERY service. That's the difference.
// ─────────────────────────────────────────────────────────────
$channel->queue_declare('shipping.notifications', false, true, false, false);
$channel->queue_bind('shipping.notifications', 'order.fanout', '');

$channel->basic_qos(0, 1, false);

echo " [SHIPPING SERVICE] Waiting for order events...\n\n";

$callback = function ($msg) {
    $order = json_decode($msg->body, true);

    echo " [SHIPPING]  ▶ New Order Received!\n";
    echo "             Order ID : {$order['id']}\n";
    echo "             Product  : {$order['product']}\n";
    echo "             Action   : Preparing shipment label...\n";
    sleep(1);
    echo "             ✓ Shipment scheduled. Label printed.\n\n";

    $msg->ack();
};

$channel->basic_consume('shipping.notifications', '', false, false, false, false, $callback);

try {
    $channel->consume();
} catch (\Throwable $e) {
    echo $e->getMessage();
}

$channel->close();
$connection->close();
