<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;

// Connect to RabbitMQ.
// Host is 'localhost' when running from the host machine (ports are exposed in docker-compose.yml).
// If running inside the container itself, change to 'rabbitmq' (the service name).
$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

// 2. Declare a queue (ensures it exists before we start listening to it)
// name: 'test_queue', passive: false, durable: false, exclusive: false, auto_delete: false
$channel->queue_declare('test_queue', false, false, false, false);

echo " [*] Waiting for messages. To exit press CTRL+C\n";

// 3. Define the callback for when a message is received
$callback = function ($msg) {
    echo ' [x] Received ', $msg->body, "\n";
};

// 4. Consume from the queue
$channel->basic_consume('test_queue', '', false, true, false, false, $callback);

// 5. Keep consuming as long as the channel is open
try {
    $channel->consume();
} catch (\Throwable $exception) {
    echo $exception->getMessage();
}

// 6. Cleanup
$channel->close();
$connection->close();
