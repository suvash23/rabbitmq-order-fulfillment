<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

// Declare the SAME durable queue as the worker
// durable: true => survives broker restart (must match worker declaration)
$channel->queue_declare('task_queue', false, true, false, false);

// Build 9 tasks with varying "weight" (dots = seconds the worker will sleep)
$tasks = [
    "Task 1.",         // 1 second  — fast
    "Task 2.",         // 1 second  — fast
    "Task 3...",       // 3 seconds — slow
    "Task 4.",         // 1 second  — fast
    "Task 5.",         // 1 second  — fast
    "Task 6...",       // 3 seconds — slow
    "Task 7.",         // 1 second  — fast
    "Task 8.",         // 1 second  — fast
    "Task 9...",       // 3 seconds — slow
];

foreach ($tasks as $data) {
    // CONCEPT: Persistent messages
    // - delivery_mode: 2 => the message is written to disk by RabbitMQ.
    // - Combined with a durable queue, messages survive a broker restart.
    // - Without this (delivery_mode: 1), messages live only in RAM and are
    //   lost if RabbitMQ crashes.
    $msg = new AMQPMessage($data, ['delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT]);

    $channel->basic_publish($msg, '', 'task_queue');
    echo " [x] Sent '{$data}'\n";
}

echo " [i] Sent " . count($tasks) . " tasks total.\n";

$channel->close();
$connection->close();
