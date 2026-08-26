<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;

/**
 * ConsumePaymentOrders — Artisan Command
 */
class ConsumePaymentOrders extends Command
{
    protected $signature = 'rabbitmq:consume:payments';
    protected $description = 'Payment Service: consume payment.# events and demonstrate DLX by rejecting invalid messages.';

    private const EXCHANGE = 'shop.events';
    private const QUEUE = 'payment.orders';
    private const BINDING_KEY = 'payment.#';

    private const DLX_EXCHANGE = 'dlx.shop';

    public function handle(): int
    {
        $this->info('');
        $this->info('╔══════════════════════════════════════════════════╗');
        $this->info('║  [PAYMENT SERVICE] Starting consumer...          ║');
        $this->info('╚══════════════════════════════════════════════════╝');
        $this->info('  Exchange  : ' . self::EXCHANGE);
        $this->info('  DLX       : ' . self::DLX_EXCHANGE);
        $this->info('  Queue     : ' . self::QUEUE);
        $this->info('  Pattern   : ' . self::BINDING_KEY);
        $this->info('  Press Ctrl+C to stop.');
        $this->info('');

        $connection = new AMQPStreamConnection(
            config('rabbitmq.host', 'rabbitmq'),
            config('rabbitmq.port', 5672),
            config('rabbitmq.user', 'user'),
            config('rabbitmq.password', 'password'),
            config('rabbitmq.vhost', '/')
        );
        $channel = $connection->channel();

        // 1. Declare the Dead Letter Exchange (DLX)
        // We use fanout because any message sent to the DLX should just go to the DLQ.
        $channel->exchange_declare(self::DLX_EXCHANGE, 'fanout', false, true, false);

        // 2. Declare the main exchange (shop.events)
        $channel->exchange_declare(self::EXCHANGE, 'topic', false, true, false);

        // 3. Declare the payment queue WITH DLX arguments
        $args = new AMQPTable([
            'x-dead-letter-exchange' => self::DLX_EXCHANGE
        ]);

        $channel->queue_declare(
            self::QUEUE,
            false,  // passive
            true,   // durable
            false,  // exclusive
            false,  // auto_delete
            false,  // nowait
            $args   // OUR DLX CONFIGURATION
        );

        // 4. Bind queue to the main exchange
        $channel->queue_bind(self::QUEUE, self::EXCHANGE, self::BINDING_KEY);

        $channel->basic_qos(0, 1, false);

        $channel->basic_consume(
            self::QUEUE,
            '',
            false,
            false, // no_ack=false -> manual ack
            false,
            false,
            function (AMQPMessage $msg) {
                $this->processMessage($msg);
            }
        );

        try {
            while ($channel->is_consuming()) {
                $channel->wait();
            }
        } catch (\Throwable $e) {
            $this->error('Consumer interrupted: ' . $e->getMessage());
        } finally {
            $channel->close();
            $connection->close();
        }

        return self::SUCCESS;
    }

    private function processMessage(AMQPMessage $msg): void
    {
        $routingKey = $msg->getRoutingKey();
        $payload = json_decode($msg->getBody(), true);

        $this->line('');
        $this->line("  ▶ <fg=cyan>{$routingKey}</>");
        $this->line("    Action   : Validating payload...");

        try {
            // Simulate a strict validation rule
            if (!isset($payload['payment_token'])) {
                throw new \InvalidArgumentException('Missing payment token in payload!');
            }

            // Normal processing...
            $this->line("    ✓ Valid    : Payload accepted.");
            $msg->ack();

        } catch (\Throwable $e) {
            $this->error("    ✗ Error  : {$e->getMessage()}");
            $this->warn("    ✗ NACK   : Permanently rejected (requeue=false). Sent to DLX.");

            // CONCEPT: nack with requeue=false
            // Because our queue has x-dead-letter-exchange configured, 
            // RabbitMQ will automatically route this message to dlx.shop.
            $msg->nack(false, false);
        }
    }
}
