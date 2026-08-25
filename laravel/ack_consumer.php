<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;

$connection = new AMQPStreamConnection('localhost', 5672, 'user', 'password');
$channel = $connection->channel();

$channel->queue_declare('ack_demo_queue', false, true, false, false);
$channel->basic_qos(0, 1, false);

// Track how many times we've seen each message (to avoid infinite requeue loops)
$attemptCount = [];

echo " [*] ACK Demo Consumer running. To exit press CTRL+C\n";
echo " [*] Listening on 'ack_demo_queue'...\n\n";

$callback = function ($msg) use (&$attemptCount) {
    $body = $msg->body;

    // Build a stable key for this message to track retries
    $key = md5($body);
    $attemptCount[$key] = ($attemptCount[$key] ?? 0) + 1;
    $attempt = $attemptCount[$key];

    echo " [>] Attempt #{$attempt} — Received: '{$body}'\n";
    sleep(1); // simulate processing time

    if (str_starts_with($body, 'GOOD:')) {
        // ─────────────────────────────────────────────
        // basic_ack($deliveryTag)
        // "I processed this message successfully."
        // RabbitMQ removes it from the queue permanently.
        // ─────────────────────────────────────────────
        $msg->ack();
        echo " [✓] ACK   — Message processed and removed from queue.\n\n";

    } elseif (str_starts_with($body, 'NACK_REQUEUE:')) {
        if ($attempt === 1) {
            // ─────────────────────────────────────────────
            // basic_nack($deliveryTag, $multiple, $requeue)
            // $multiple=false → only this one message
            // $requeue=true   → put it BACK in the queue for another attempt
            //
            // Use case: transient errors (DB timeout, API blip).
            // WARNING: without a retry limit this creates an infinite loop!
            //          In Phase 10 we'll use a Dead Letter Exchange (DLX) to
            //          cap retries properly.
            // ─────────────────────────────────────────────
            $msg->nack(false, true);
            echo " [↩] NACK  — Transient error. Message re-queued (will retry once).\n\n";
        } else {
            // Second attempt — treat as success to avoid infinite loop
            $msg->ack();
            echo " [✓] ACK   — Retry succeeded! Message acknowledged.\n\n";
        }

    } elseif (str_starts_with($body, 'NACK_DROP:')) {
        // ─────────────────────────────────────────────
        // basic_nack($deliveryTag, $multiple=false, $requeue=false)
        // $requeue=false → discard the message permanently.
        //
        // Use case: permanently bad data (e.g. malformed JSON that
        //           will never be valid). Retrying won't help.
        // Note: if a Dead Letter Exchange is configured, the message
        //       is routed there instead of being silently dropped.
        // ─────────────────────────────────────────────
        $msg->nack(false, false);
        echo " [✗] NACK  — Permanently bad message. Discarded (not re-queued).\n\n";

    } elseif (str_starts_with($body, 'REJECT:')) {
        // ─────────────────────────────────────────────
        // basic_reject($deliveryTag, $requeue)
        // Functionally identical to nack with $multiple=false.
        // The key difference: reject operates on ONE message only,
        // while nack supports batch-rejection via $multiple=true.
        //
        // Use case: same as NACK_DROP but some codebases prefer the
        //           explicit "reject" semantics for clarity.
        // ─────────────────────────────────────────────
        $msg->reject(false);
        echo " [✗] REJECT — Message explicitly rejected. Discarded (not re-queued).\n\n";
    }
};

// 4th arg 'no_ack' = false → we handle all acks manually
$channel->basic_consume('ack_demo_queue', '', false, false, false, false, $callback);

try {
    $channel->consume();
} catch (\Throwable $e) {
    echo $e->getMessage();
}

$channel->close();
$connection->close();
