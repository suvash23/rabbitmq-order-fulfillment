<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

// ─────────────────────────────────────────────────────────────
// CONCEPT: Topic Exchange
//
// type: 'topic' — routes based on routing key PATTERNS.
//
// Routing keys are dot-separated words:  "order.placed"
//                                        "payment.failed"
//                                        "shipment.dispatched"
//
// Binding patterns use two wildcards:
//   *  matches exactly ONE word     → "order.*"  matches "order.placed"
//                                                but NOT "order.placed.urgent"
//   #  matches ZERO or MORE words   → "order.#"  matches "order.placed"
//                                                AND     "order.placed.urgent"
//                                                AND     "order.anything.else.here"
//
// If no wildcard: it's an exact match (same as a direct exchange).
// ─────────────────────────────────────────────────────────────
$channel->exchange_declare('shop.events', 'topic', false, true, false);

// 5 events with different routing keys:
$events = [
    // routing key             payload
    ['order.placed', ['id' => 'ORD-201', 'product' => 'Keyboard', 'total' => 89.99]],
    ['order.cancelled', ['id' => 'ORD-202', 'reason' => 'Customer request']],
    ['payment.failed', ['id' => 'PAY-301', 'order' => 'ORD-203', 'reason' => 'Card declined']],
    ['order.updated', ['id' => 'ORD-204', 'field' => 'address', 'new' => '42 Main St']],
    ['shipment.dispatched', ['id' => 'SHP-401', 'order' => 'ORD-201', 'carrier' => 'FedEx']],
];

echo " [*] Publishing to 'shop.events' (topic exchange)...\n\n";

foreach ($events as [$routingKey, $payload]) {
    $body = json_encode($payload);
    $msg = new AMQPMessage($body, [
        'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
        'content_type' => 'application/json',
    ]);
    $channel->basic_publish($msg, 'shop.events', $routingKey);
    echo " [x] routing_key='{$routingKey}' → {$body}\n";
}

echo "\n [i] Published " . count($events) . " events.\n";
echo " [i] Who receives what depends on each consumer's binding pattern.\n";

$channel->close();
$connection->close();
