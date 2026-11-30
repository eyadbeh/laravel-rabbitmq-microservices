<?php

namespace App\Infrastructure\Messaging;

use App\Application\Commands\ReserveStock\ReserveStockCommand;
use App\Application\Commands\ReserveStock\ReserveStockHandler;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Validator;
use PhpAmqpLib\Message\AMQPMessage;

/**
 * Consumes `order.created` events from `orders_queue` and delegates stock
 * reservation to `ReserveStockHandler`.
 *
 * ACK / NACK rules:
 * - Valid event processed (stock reserved, stock rejected, or duplicate): returns true → ACK.
 * - Invalid / malformed payload: logs error and returns false → NACK (requeue=false → orders_dlq).
 * - Unexpected transient exception (e.g., DB unavailable): exception propagates → controlled retry via orders_retry_exchange → orders_dlq.
 */
class OrderCreatedConsumer extends RabbitMQConsumer
{
    public function __construct(
        RabbitMQConnection                    $connection,
        private readonly ReserveStockHandler  $reserveStockHandler,
    ) {
        parent::__construct($connection);
    }

    protected function retryExchange(): ?string
    {
        return 'orders_retry_exchange';
    }

    /**
     * Public entry point for handling a decoded event payload.
     *
     * Exposed so tests can exercise validation and CQRS delegation directly
     * alongside full AMQP integration tests.
     */
    public function processPayload(array $payload, ?AMQPMessage $amqpMessage = null): bool
    {
        $errors = $this->validatePayload($payload);

        if (! empty($errors)) {
            Log::error('OrderCreatedConsumer: Invalid message payload — routing to DLQ', [
                'errors'  => $errors,
                'payload' => $payload,
            ]);

            return false;
        }

        $data = $payload['data'];

        $command = new ReserveStockCommand(
            orderId:       $data['order_id'],
            productId:     $data['product_id'],
            quantity:      $data['quantity'],
            eventId:       $payload['event_id'],
            correlationId: $payload['correlation_id'] ?? $payload['event_id'],
        );

        $result = $this->reserveStockHandler->handle($command);

        Log::info('OrderCreatedConsumer: Handled order.created event', [
            'event_id'        => $command->eventId,
            'order_id'        => $command->orderId,
            'duplicate'       => $result['duplicate'] ?? false,
            'reserved'        => $result['success'],
            'reason'          => $result['reason'] ?? null,
            'outbox_event_id' => $result['outbox_event_id'] ?? null,
        ]);

        // Returning true sends basic_ack for both reserved and business-rejected orders
        return true;
    }

    protected function handleMessage(array $payload, AMQPMessage $amqpMessage): bool
    {
        return $this->processPayload($payload, $amqpMessage);
    }

    /**
     * Validate the incoming event envelope and order.created payload fields.
     *
     * @return array<string, mixed> Validation errors (empty if valid)
     */
    private function validatePayload(array $payload): array
    {
        $validator = Validator::make($payload, [
            'event_id'       => ['required', 'string', 'min:1', 'max:255'],
            'event'          => ['required', 'string', 'in:order.created'],
            'version'        => ['required', 'integer', 'in:1'],
            'occurred_at'    => ['sometimes', 'string'],
            'correlation_id' => ['sometimes', 'nullable', 'string', 'max:255'],
            'data'           => ['required', 'array'],
            'data.order_id'  => ['required', 'integer', 'min:1'],
            'data.product_id'=> ['required', 'integer', 'min:1'],
            'data.quantity'  => ['required', 'integer', 'min:1'],
        ]);

        $errors = $validator->errors()->toArray();

        // Guard against PHP type juggling (e.g., booleans passing FILTER_VALIDATE_INT)
        foreach (['order_id', 'product_id', 'quantity'] as $field) {
            if (isset($payload['data'][$field]) && ! is_int($payload['data'][$field])) {
                $errors["data.{$field}"][] = "The data.{$field} field must be a strict integer.";
            }
        }

        if (isset($payload['version']) && ! is_int($payload['version'])) {
            $errors['version'][] = 'The version field must be a strict integer.';
        }

        return $errors;
    }
}
