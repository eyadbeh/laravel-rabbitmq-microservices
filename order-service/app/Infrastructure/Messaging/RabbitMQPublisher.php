<?php

namespace App\Infrastructure\Messaging;

use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;
use Illuminate\Support\Facades\Log;

/**
 * Publishes messages to RabbitMQ with Publisher Confirms and mandatory routing.
 *
 * Key features:
 * - Publisher Confirms: We KNOW the broker accepted the message.
 * - Mandatory publishing: If no queue is bound to the routing key, the message
 *   is returned to us instead of being silently dropped.
 * - Persistent messages: Survive broker restarts.
 * - Return handling: Logs and reports unroutable messages.
 */
class RabbitMQPublisher
{
    private ?AMQPChannel $channel = null;
    private bool $messageReturned = false;
    private ?string $returnReason = null;

    public function __construct(
        private readonly RabbitMQConnection $connection,
    ) {}

    /**
     * Publish an array payload (JSON-encoded) to an exchange with publisher confirms.
     *
     * @param  string $exchange    Target exchange name
     * @param  string $routingKey  Routing key for the message
     * @param  array  $payload     Message payload (will be JSON-encoded)
     * @param  array  $headers     Optional AMQP headers
     * @param  array  $properties  Optional AMQP message properties (e.g., expiration)
     * @return bool   True if the broker confirmed receipt
     *
     * @throws \RuntimeException If the message was returned (unroutable) or not confirmed
     */
    public function publish(
        string $exchange,
        string $routingKey,
        array  $payload,
        array  $headers = [],
        array  $properties = [],
    ): bool {
        $rawBody = json_encode($payload, JSON_THROW_ON_ERROR);

        if (! isset($properties['message_id']) && isset($payload['event_id'])) {
            $properties['message_id'] = $payload['event_id'];
        }

        return $this->publishRaw($exchange, $routingKey, $rawBody, $headers, $properties);
    }

    /**
     * Publish a raw message body (useful for retries where exact payload bytes must be preserved).
     *
     * @throws \RuntimeException If the message was returned (unroutable) or not confirmed
     */
    public function publishRaw(
        string $exchange,
        string $routingKey,
        string $rawBody,
        array  $headers = [],
        array  $properties = [],
    ): bool {
        $channel = $this->getChannel();

        $this->messageReturned = false;
        $this->returnReason = null;

        $decodedForLog = json_decode($rawBody, true);
        $eventIdForLog = is_array($decodedForLog) ? ($decodedForLog['event_id'] ?? 'unknown') : 'raw';

        $messageProperties = array_merge([
            'content_type'  => 'application/json',
            'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
            'message_id'    => $eventIdForLog !== 'unknown' && $eventIdForLog !== 'raw'
                ? $eventIdForLog
                : uniqid('msg_', true),
            'timestamp'     => time(),
            'app_id'        => config('app.name', 'laravel'),
        ], $properties);

        if (! empty($headers)) {
            $messageProperties['application_headers'] = new AMQPTable($headers);
        }

        $message = new AMQPMessage($rawBody, $messageProperties);

        Log::info('RabbitMQ: Publishing message', [
            'exchange'    => $exchange,
            'routing_key' => $routingKey,
            'event_id'    => $eventIdForLog,
            'retry_count' => $headers['x-retry-count'] ?? 0,
        ]);

        // Publish with mandatory=true: broker MUST route to at least one queue
        $channel->basic_publish(
            msg:         $message,
            exchange:    $exchange,
            routing_key: $routingKey,
            mandatory:   true,
        );

        // Wait for the broker to confirm receipt
        $channel->wait_for_pending_acks_returns(timeout: 5);

        if ($this->messageReturned) {
            Log::error('RabbitMQ: Message returned — unroutable', [
                'exchange'    => $exchange,
                'routing_key' => $routingKey,
                'reason'      => $this->returnReason,
            ]);

            throw new \RuntimeException(
                "Message returned by broker (unroutable): {$this->returnReason}"
            );
        }

        Log::info('RabbitMQ: Message confirmed by broker', [
            'exchange'    => $exchange,
            'routing_key' => $routingKey,
            'event_id'    => $eventIdForLog,
        ]);

        return true;
    }

    /**
     * Close the publisher channel.
     */
    public function close(): void
    {
        if ($this->channel !== null && $this->channel->is_open()) {
            try {
                $this->channel->close();
            } catch (\Throwable $e) {
                Log::warning('RabbitMQ Publisher: Error closing channel', [
                    'error' => $e->getMessage(),
                ]);
            }
        }

        $this->channel = null;
    }

    /**
     * Get or create the publisher channel with confirms and return handling.
     */
    private function getChannel(): AMQPChannel
    {
        if ($this->channel !== null && $this->channel->is_open()) {
            return $this->channel;
        }

        $connection = $this->connection->get();
        $this->channel = $connection->channel();

        // Enable Publisher Confirms mode
        $this->channel->confirm_select();

        // Set up return listener for mandatory messages that couldn't be routed
        $this->channel->set_return_listener(function (
            int         $replyCode,
            string      $replyText,
            string      $exchange,
            string      $routingKey,
            AMQPMessage $message,
        ): void {
            $this->messageReturned = true;
            $this->returnReason = "[$replyCode] $replyText (exchange: $exchange, key: $routingKey)";

            Log::error('RabbitMQ: Mandatory message returned', [
                'reply_code'  => $replyCode,
                'reply_text'  => $replyText,
                'exchange'    => $exchange,
                'routing_key' => $routingKey,
                'message_id'  => $message->has('message_id') ? $message->get('message_id') : null,
            ]);
        });

        $this->channel->set_ack_handler(function (AMQPMessage $message): void {
            // Broker confirmed receipt.
        });

        $this->channel->set_nack_handler(function (AMQPMessage $message): void {
            Log::error('RabbitMQ: Broker NACKed a message — message was not accepted');

            throw new \RuntimeException('Broker NACKed the published message');
        });

        return $this->channel;
    }
}
