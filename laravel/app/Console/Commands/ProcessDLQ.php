<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

/**
 * ProcessDLQ — Artisan Command
 */
class ProcessDLQ extends Command
{
    protected $signature = 'rabbitmq:process:dlq';
    protected $description = 'DLQ Processor: inspects rejected/poison messages from the dlq.payments queue.';

    private const DLX_EXCHANGE = 'dlx.shop';
    private const DLQ_QUEUE = 'dlq.payments';

    public function handle(): int
    {
        $this->info('');
        $this->info('╔══════════════════════════════════════════════════╗');
        $this->info('║  [DEAD LETTER QUEUE (DLQ) PROCESSOR]             ║');
        $this->info('╚══════════════════════════════════════════════════╝');
        $this->info('  DLX       : ' . self::DLX_EXCHANGE);
        $this->info('  DLQ       : ' . self::DLQ_QUEUE);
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

        // 1. Declare properties
        $channel->exchange_declare(self::DLX_EXCHANGE, 'fanout', false, true, false);

        $channel->queue_declare(self::DLQ_QUEUE, false, true, false, false);

        // 2. Bind DLQ to DLX
        $channel->queue_bind(self::DLQ_QUEUE, self::DLX_EXCHANGE);

        $channel->basic_qos(0, 1, false);

        $channel->basic_consume(
            self::DLQ_QUEUE,
            '',
            false,
            false, // no_ack=false -> manual ack
            false,
            false,
            function (AMQPMessage $msg) {
                $this->processPoisonMessage($msg);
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

    private function processPoisonMessage(AMQPMessage $msg): void
    {
        $this->line('');
        $this->error('  ▶ Received poison message!');

        // Inspect the x-death headers injected by RabbitMQ when it dead-lettered the message
        $headers = [];
        if ($msg->has('application_headers')) {
            $headersTable = $msg->get('application_headers')->getNativeData();
            if (isset($headersTable['x-death'])) {
                // x-death is an array of tables detailing the death events
                $deathInfo = $headersTable['x-death'][0];
                $this->line("    Original Routing Key: <fg=red>{$deathInfo['routing-keys'][0]}</>");
                $this->line("    Death Reason: <fg=red>{$deathInfo['reason']}</>"); // e.g. "rejected" or "expired"
                $this->line("    Original Queue: <fg=yellow>{$deathInfo['queue']}</>");
            }
        } else {
            $this->line("    Original Routing Key: <fg=red>{$msg->getRoutingKey()}</>");
        }

        $this->line("    Action: Alerting admin & archiving message... (ack)");

        // Once we've handled the dead letter (e.g. saved it to a database for manual review),
        // we acknowledge it so it's finally removed from the DLQ.
        $msg->ack();
    }
}
