<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

// Durable queue so messages survive a broker restart
$channel->queue_declare('ack_demo_queue', false, true, false, false);

// We send 6 messages — the prefix tells the consumer how to handle each one:
//   GOOD:         → ack()             — success, remove from queue
//   NACK_REQUEUE: → nack(requeue=true)  — failure, put back in queue (will be retried once)
//   NACK_DROP:    → nack(requeue=false) — failure, discard permanently
//   REJECT:       → reject(requeue=false)— same as nack_drop but uses basic_reject (single-msg only)
$messages = [
    "GOOD:Order #101 processed",
    "NACK_REQUEUE:Order #102 — transient DB error, please retry",
    "GOOD:Order #103 processed",
    "NACK_DROP:Order #104 — permanently malformed, drop it",
    "REJECT:Order #105 — invalid payload, rejected",
    "GOOD:Order #106 processed",
];

foreach ($messages as $data) {
    $msg = new AMQPMessage($data, ['delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT]);
    $channel->basic_publish($msg, '', 'ack_demo_queue');
    echo " [x] Sent: '{$data}'\n";
}

echo "\n [i] Sent " . count($messages) . " messages to 'ack_demo_queue'.\n";

$channel->close();
$connection->close();
