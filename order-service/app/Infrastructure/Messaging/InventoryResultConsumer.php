<?php

namespace App\Infrastructure\Messaging;

use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusCommand;
use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusHandler;
use App\Domain\Orders\Enums\OrderStatus;
use Illuminate\Database\Eloquent\ModelNotFoundException;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\Facades\Validator;
use PhpAmqpLib\Message\AMQPMessage;

/**
 * Consumes `inventory.reserved` and `inventory.rejected` events from
 * `inventory_results_queue` and updates order status via `UpdateOrderStatusHandler`.
 *
 * ACK / NACK rules:
 * - Valid event processed or confirmed duplicate: returns true → ACK.
 * - Invalid payload, missing order, or invalid state transition: returns false → NACK (→ inventory_events_dlq).
 * - Unexpected transient exception (e.g., DB error): exception propagates → controlled retry via inventory_retry_exchange → inventory_events_dlq.
 */
class InventoryResultConsumer extends RabbitMQConsumer
{
    public function __construct(
        RabbitMQConnection                        $connection,
        private readonly UpdateOrderStatusHandler $updateOrderStatusHandler,
    ) {
        parent::__construct($connection);
    }

    protected function retryExchange(): ?string
    {
        return 'inventory_retry_exchange';
    }

    /**
     * Public entry point for processing a decoded event payload.
     */
    public function processPayload(array $payload, ?AMQPMessage $amqpMessage = null): bool
    {
        $errors = $this->validatePayload($payload);

        if (! empty($errors)) {
            Log::error('InventoryResultConsumer: Invalid message payload — routing to DLQ', [
                'errors'  => $errors,
                'payload' => $payload,
            ]);

            return false;
        }

        $data  = $payload['data'];
        $event = $payload['event'];

        $command = new UpdateOrderStatusCommand(
            orderId:   $data['order_id'],
            newStatus: $event === 'inventory.reserved' ? OrderStatus::Confirmed : OrderStatus::Rejected,
            eventId:   $payload['event_id'],
            reason:    $event === 'inventory.rejected' ? $data['reason'] : null,
        );

        try {
            $order = $this->updateOrderStatusHandler->handle($command);

            Log::info('InventoryResultConsumer: Handled inventory result event', [
                'event_id'       => $command->eventId,
                'event'          => $event,
                'order_id'       => $order->id,
                'order_status'   => $order->status->value,
                'correlation_id' => $payload['correlation_id'] ?? null,
            ]);

            return true;
        } catch (\DomainException|ModelNotFoundException $e) {
            // Permanent business/state conflict or nonexistent order → route to DLQ immediately
            Log::error('InventoryResultConsumer: Permanent failure — routing to DLQ', [
                'event_id' => $command->eventId,
                'event'    => $event,
                'order_id' => $command->orderId,
                'error'    => $e->getMessage(),
            ]);

            return false;
        }
    }

    protected function handleMessage(array $payload, AMQPMessage $amqpMessage): bool
    {
        return $this->processPayload($payload, $amqpMessage);
    }

    /**
     * Validate the incoming inventory result payload contract.
     *
     * @return array<string, mixed>
     */
    private function validatePayload(array $payload): array
    {
        $event = $payload['event'] ?? null;

        $rules = [
            'event_id'        => ['required', 'string', 'min:1', 'max:255'],
            'event'           => ['required', 'string', 'in:inventory.reserved,inventory.rejected'],
            'version'         => ['required', 'integer', 'in:1'],
            'occurred_at'     => ['sometimes', 'string'],
            'correlation_id'  => ['sometimes', 'nullable', 'string', 'max:255'],
            'data'            => ['required', 'array'],
            'data.order_id'   => ['required', 'integer', 'min:1'],
            'data.product_id' => ['required', 'integer', 'min:1'],
        ];

        $strictIntFields = ['order_id', 'product_id'];

        if ($event === 'inventory.reserved') {
            $rules['data.quantity_reserved'] = ['required', 'integer', 'min:1'];
            $rules['data.remaining_stock']   = ['required', 'integer', 'min:0'];
            $strictIntFields[] = 'quantity_reserved';
            $strictIntFields[] = 'remaining_stock';
        } elseif ($event === 'inventory.rejected') {
            $rules['data.quantity_requested'] = ['required', 'integer', 'min:1'];
            $rules['data.reason']             = ['required', 'string', 'min:1', 'max:255'];
            $strictIntFields[] = 'quantity_requested';
        }

        $validator = Validator::make($payload, $rules);
        $errors = $validator->errors()->toArray();

        foreach ($strictIntFields as $field) {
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
