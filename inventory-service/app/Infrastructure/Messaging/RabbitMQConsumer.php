<?php

namespace App\Infrastructure\Messaging;

use Illuminate\Support\Facades\Log;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;

/**
 * Base RabbitMQ consumer with manual ACK, controlled delayed retries, and DLQ routing.
 *
 * Failure policy:
 * - Handler returns true          → basic_ack() (processed or confirmed duplicate).
 * - Malformed JSON (\JsonException) → basic_nack(requeue=false) → DLQ immediately.
 * - Handler returns false         → basic_nack(requeue=false) → DLQ immediately (permanent failure).
 * - Unexpected \Throwable         → controlled retry via TTL retry exchange (up to maxRetries),
 *                                   tracking `x-retry-count`; routes to DLQ once exhausted.
 */
abstract class RabbitMQConsumer
{
    private ?AMQPChannel $channel = null;
    private ?RabbitMQPublisher $retryPublisher = null;
    private bool $shouldStop = false;
    private ?int $maxMessages = null;
    private int $processedCount = 0;

    protected int $maxRetries;
    protected int $retryDelayMs;

    public function __construct(
        protected readonly RabbitMQConnection $connection,
    ) {
        $this->maxRetries   = (int) (config('services.rabbitmq.max_retries') ?? 3);
        $this->retryDelayMs = (int) (config('services.rabbitmq.retry_delay_ms') ?? 1000);
    }

    /**
     * Override default retry policy (useful for CLI flags and fast tests).
     */
    public function configureRetries(int $maxRetries, int $retryDelayMs): static
    {
        $this->maxRetries   = max(0, $maxRetries);
        $this->retryDelayMs = max(1, $retryDelayMs);

        return $this;
    }

    /**
     * Exchange name used for TTL-delayed retries on transient failures.
     * Subclasses return null to disable retries and dead-letter immediately.
     */
    protected function retryExchange(): ?string
    {
        return null;
    }

    /**
     * Process a single message. Implementations must:
     * - Return true on success or confirmed duplicate (sends basic_ack).
     * - Return false on permanent failure/invalid payload (sends directly to DLQ).
     * - Throw \Throwable on transient failures (triggers controlled retry → DLQ).
     */
    abstract protected function handleMessage(array $payload, AMQPMessage $amqpMessage): bool;

    /**
     * Start consuming from the given queue.
     *
     * @param  string   $queue       Queue name to consume from
     * @param  string   $consumerTag Consumer tag for identification
     * @param  int|null $maxMessages Stop after processing this many messages (null = run continuously)
     */
    public function consume(string $queue, string $consumerTag = '', ?int $maxMessages = null): void
    {
        $this->shouldStop = false;
        $this->maxMessages = $maxMessages;
        $this->processedCount = 0;

        $channel = $this->getChannel();

        $channel->basic_qos(
            prefetch_size:  0,
            prefetch_count: 1,
            a_global:       false,
        );

        Log::info('RabbitMQ Consumer: Starting', [
            'queue'          => $queue,
            'consumer_tag'   => $consumerTag ?: '(auto)',
            'max_retries'    => $this->maxRetries,
            'retry_delay_ms' => $this->retryDelayMs,
        ]);

        $channel->basic_consume(
            queue:        $queue,
            consumer_tag: $consumerTag,
            no_local:     false,
            no_ack:       false,  // CRITICAL: Manual ACK mode
            exclusive:    false,
            nowait:       false,
            callback:     fn (AMQPMessage $msg) => $this->processMessage($msg),
        );

        $this->registerSignalHandlers();

        while ($channel->is_consuming() && ! $this->shouldStop) {
            try {
                $channel->wait(timeout: 10);
            } catch (\PhpAmqpLib\Exception\AMQPTimeoutException) {
                continue;
            } catch (\Throwable $e) {
                Log::error('RabbitMQ Consumer: Error in consume loop', [
                    'error' => $e->getMessage(),
                ]);

                if (! $this->connection->isConnected()) {
                    Log::error('RabbitMQ Consumer: Connection lost, stopping');
                    break;
                }
            }
        }

        Log::info('RabbitMQ Consumer: Stopped', ['queue' => $queue]);
    }

    /**
     * Signal the consumer to stop after the current message.
     */
    public function stop(): void
    {
        $this->shouldStop = true;
        Log::info('RabbitMQ Consumer: Graceful shutdown requested');
    }

    /**
     * Close consumer and retry publisher channels cleanly.
     */
    public function close(): void
    {
        if ($this->retryPublisher !== null) {
            $this->retryPublisher->close();
            $this->retryPublisher = null;
        }

        if ($this->channel !== null && $this->channel->is_open()) {
            try {
                $this->channel->close();
            } catch (\Throwable $e) {
                Log::warning('RabbitMQ Consumer: Error closing channel', [
                    'error' => $e->getMessage(),
                ]);
            }
        }

        $this->channel = null;
    }

    /**
     * Extract current retry count from AMQP message headers.
     */
    public function getRetryCount(AMQPMessage $message): int
    {
        $headers = $this->extractHeaders($message);

        return (int) ($headers['x-retry-count'] ?? 0);
    }

    /**
     * Process a single AMQP message: decode, delegate, ACK / retry / DLQ.
     */
    private function processMessage(AMQPMessage $message): void
    {
        $deliveryTag = $message->getDeliveryTag();
        $retryCount  = $this->getRetryCount($message);

        try {
            $body    = $message->getBody();
            $payload = json_decode($body, associative: true, flags: JSON_THROW_ON_ERROR);

            if (! is_array($payload)) {
                throw new \JsonException('JSON root must decode to an associative object.');
            }

            Log::info('RabbitMQ Consumer: Received message', [
                'delivery_tag' => $deliveryTag,
                'event_id'     => $payload['event_id'] ?? 'unknown',
                'event'        => $payload['event'] ?? 'unknown',
                'retry_count'  => $retryCount,
                'redelivered'  => $message->isRedelivered(),
            ]);

            $success = $this->handleMessage($payload, $message);

            if ($success) {
                $message->ack();

                Log::info('RabbitMQ Consumer: Message ACKed', [
                    'delivery_tag' => $deliveryTag,
                    'event_id'     => $payload['event_id'] ?? 'unknown',
                ]);
            } else {
                // Permanent failure (invalid payload, invalid state transition, etc.)
                Log::warning('RabbitMQ Consumer: Permanent failure — sending directly to DLQ', [
                    'delivery_tag' => $deliveryTag,
                    'event_id'     => $payload['event_id'] ?? 'unknown',
                ]);

                $message->nack(requeue: false);
            }

        } catch (\JsonException $e) {
            // Malformed JSON — permanent failure, send to DLQ immediately without retry
            Log::error('RabbitMQ Consumer: Malformed JSON — sending directly to DLQ', [
                'delivery_tag' => $deliveryTag,
                'error'        => $e->getMessage(),
                'body_preview' => substr($message->getBody(), 0, 200),
            ]);

            $message->nack(requeue: false);

        } catch (\Throwable $e) {
            // Transient or unexpected processing failure
            $this->handleTransientFailure($message, $e, $retryCount);
        } finally {
            $this->processedCount++;

            if ($this->maxMessages !== null && $this->processedCount >= $this->maxMessages) {
                $this->stop();
            }
        }
    }

    /**
     * Handle transient failures with controlled retries via TTL retry exchange,
     * falling back to DLQ once maxRetries is exhausted.
     */
    private function handleTransientFailure(AMQPMessage $message, \Throwable $exception, int $currentRetryCount): void
    {
        $deliveryTag   = $message->getDeliveryTag();
        $retryExchange = $this->retryExchange();

        if ($retryExchange !== null && $currentRetryCount < $this->maxRetries) {
            $nextRetry = $currentRetryCount + 1;

            try {
                $this->publishToRetryQueue($message, $retryExchange, $nextRetry, $exception);

                // Acknowledge original only AFTER the delayed retry message is confirmed
                $message->ack();

                Log::warning('RabbitMQ Consumer: Scheduled controlled retry', [
                    'delivery_tag'   => $deliveryTag,
                    'retry_exchange' => $retryExchange,
                    'attempt'        => $nextRetry,
                    'max_retries'    => $this->maxRetries,
                    'delay_ms'       => $this->retryDelayMs,
                    'error'          => $exception->getMessage(),
                ]);

                return;
            } catch (\Throwable $retryPublishError) {
                Log::error('RabbitMQ Consumer: Failed to schedule retry — falling back to DLQ', [
                    'delivery_tag' => $deliveryTag,
                    'retry_error'  => $retryPublishError->getMessage(),
                    'orig_error'   => $exception->getMessage(),
                ]);

                $message->nack(requeue: false);

                return;
            }
        }

        Log::error('RabbitMQ Consumer: Retries exhausted — routing message to DLQ', [
            'delivery_tag' => $deliveryTag,
            'retry_count'  => $currentRetryCount,
            'max_retries'  => $this->maxRetries,
            'error'        => $exception->getMessage(),
        ]);

        // NACK without requeue triggers RabbitMQ's configured DLX → DLQ
        $message->nack(requeue: false);
    }

    /**
     * Republish message to the delayed retry exchange with incremented x-retry-count.
     */
    private function publishToRetryQueue(
        AMQPMessage $message,
        string      $retryExchange,
        int         $nextRetry,
        \Throwable  $exception,
    ): void {
        $headers = $this->extractHeaders($message);

        // Let RabbitMQ manage x-death fresh on each dead-letter cycle
        unset($headers['x-death']);

        $nowIso = now()->toISOString();
        $headers['x-retry-count']     = $nextRetry;
        $headers['x-last-error']      = substr($exception->getMessage(), 0, 500);
        $headers['x-last-failed-at']  = $nowIso;
        $headers['x-first-failed-at'] ??= $nowIso;

        $properties = [
            'expiration' => (string) $this->retryDelayMs,
        ];

        if ($message->has('message_id')) {
            $properties['message_id'] = $message->get('message_id');
        }

        $routingKey = $message->getRoutingKey() ?: '';

        $this->getRetryPublisher()->publishRaw(
            exchange:   $retryExchange,
            routingKey: $routingKey,
            rawBody:    $message->getBody(),
            headers:    $headers,
            properties: $properties,
        );
    }

    /**
     * Extract native PHP associative headers from an AMQPMessage.
     *
     * @return array<string, mixed>
     */
    private function extractHeaders(AMQPMessage $message): array
    {
        $properties = $message->get_properties();

        if (
            isset($properties['application_headers'])
            && $properties['application_headers'] instanceof AMQPTable
        ) {
            return $properties['application_headers']->getNativeData();
        }

        return [];
    }

    private function getRetryPublisher(): RabbitMQPublisher
    {
        if ($this->retryPublisher === null) {
            $this->retryPublisher = new RabbitMQPublisher($this->connection);
        }

        return $this->retryPublisher;
    }

    private function registerSignalHandlers(): void
    {
        if (! extension_loaded('pcntl')) {
            Log::info('RabbitMQ Consumer: pcntl not available — use Ctrl+C to stop');
            return;
        }

        pcntl_async_signals(true);

        pcntl_signal(SIGINT, fn () => $this->stop());
        pcntl_signal(SIGTERM, fn () => $this->stop());

        Log::info('RabbitMQ Consumer: Signal handlers registered (SIGINT, SIGTERM)');
    }

    private function getChannel(): AMQPChannel
    {
        if ($this->channel !== null && $this->channel->is_open()) {
            return $this->channel;
        }

        $connection = $this->connection->get();
        $this->channel = $connection->channel();

        return $this->channel;
    }
}
