<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

// ─────────────────────────────────────────────────────────────
// CONCEPT: Declaring an Exchange
//
// exchange_declare($name, $type, $passive, $durable, $auto_delete)
//
// - type: 'fanout' => broadcast to ALL bound queues
// - durable: true  => the exchange survives a broker restart
// - auto_delete: false => don't delete when last consumer leaves
//
// Unlike Phase 3 where we published to the *default exchange*,
// here we explicitly declare a named exchange and publish to it.
// ─────────────────────────────────────────────────────────────
$channel->exchange_declare('order.fanout', 'fanout', false, true, false);

$orders = [
    ['id' => 'ORD-001', 'product' => 'Laptop', 'qty' => 1, 'total' => 1299.99],
    ['id' => 'ORD-002', 'product' => 'Headphones', 'qty' => 2, 'total' => 79.98],
    ['id' => 'ORD-003', 'product' => 'Desk Chair', 'qty' => 1, 'total' => 349.00],
];

foreach ($orders as $order) {
    $payload = json_encode($order);

    $msg = new AMQPMessage($payload, [
        'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
        'content_type' => 'application/json',
    ]);

    // ─────────────────────────────────────────────────────────
    // CONCEPT: Publishing to a Fanout Exchange
    //
    // basic_publish($msg, $exchange, $routingKey)
    //
    // - $exchange = 'order.fanout' => our named exchange
    // - $routingKey = '' => IGNORED by fanout exchanges!
    //   Fanout broadcasts to ALL bound queues regardless.
    // ─────────────────────────────────────────────────────────
    $channel->basic_publish($msg, 'order.fanout', '');
    echo " [x] Published order: {$payload}\n";
}

echo "\n [i] All orders published to 'order.fanout' exchange.\n";
echo " [i] Every service bound to this exchange will receive ALL 3 orders.\n";

$channel->close();
$connection->close();
