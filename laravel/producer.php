<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

// Connect to RabbitMQ.
// Host is 'localhost' when running from the host machine (ports are exposed in docker-compose.yml).
// If running inside the container itself, change to 'rabbitmq' (the service name).
$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

// 2. Declare a queue (ensures it exists before we send messages)
// We declare it here again because we don't know whether the producer or consumer will run first
$channel->queue_declare('test_queue', false, false, false, false);

// 3. Create the message
$data = "Hello World! Time: " . date("H:i:s");
$msg = new AMQPMessage($data);

// 4. Publish the message 
// We publish to the default exchange (empty string) and use the queue name as the routing key
$channel->basic_publish($msg, '', 'test_queue');

echo " [x] Sent '", $data, "'\n";

// 5. Cleanup
$channel->close();
$connection->close();
