<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

// CONCEPT: Durable queue
// - durable: true  => the queue survives a RabbitMQ broker restart
// - We MUST declare it the same way in both the producer and worker
$channel->queue_declare('task_queue', false, true, false, false);

// CONCEPT: Prefetch count (QoS — Quality of Service)
// - basic_qos(0, 1, false) means: "Don't give me more than 1 unacknowledged message at a time."
// - Without this, RabbitMQ uses round-robin (dumb) — it pre-dispatches tasks evenly
//   regardless of how busy each worker is. A slow worker can get overloaded while
//   a fast worker sits idle.
// - With prefetch=1, RabbitMQ only sends a new message to this worker AFTER it
//   has acknowledged (finished) the previous one. THIS is fair dispatch.
$channel->basic_qos(0, 1, false);

echo " [*] Worker waiting for tasks. To exit press CTRL+C\n";

$callback = function ($msg) {
    $body = $msg->body;
    echo " [>] Received: '{$body}'\n";

    // Simulate work: count dots in the message body, sleep that many seconds
    // e.g. "Task 1."  => 1 second  (quick task)
    //      "Task 2.." => 2 seconds (medium task)
    $dots = substr_count($body, '.');
    sleep($dots);

    echo " [✓] Done processing: '{$body}' ({$dots}s)\n";

    // CONCEPT: Manual Acknowledgement
    // - basic_ack tells RabbitMQ "I finished this message, you can remove it from the queue."
    // - If we crash before ack-ing, RabbitMQ re-queues the message for another worker.
    // - Without manual ack (auto_ack: true), RabbitMQ removes the message the instant
    //   it's delivered — even if the worker crashes mid-processing. That's data loss!
    $msg->ack();
};

// Note: 4th argument 'no_ack' is FALSE — we handle acks manually
$channel->basic_consume('task_queue', '', false, false, false, false, $callback);

try {
    $channel->consume();
} catch (\Throwable $exception) {
    echo $exception->getMessage();
}

$channel->close();
$connection->close();
