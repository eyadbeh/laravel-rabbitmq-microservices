<?php

namespace App\Application\Commands\CreateOrder;

use App\Application\Events\OrderCreated;
use App\Domain\Orders\Enums\OrderStatus;
use App\Domain\Orders\Models\Order;
use App\Infrastructure\Persistence\OutboxMessage;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;

/**
 * Handles order creation with Transactional Outbox.
 *
 * Responsibilities:
 * 1. Persist the order with Pending status.
 * 2. Write an OrderCreated event to the outbox — in the SAME transaction.
 *
 * The order and the outbox record are committed atomically.
 * A separate background process (PublishOutboxCommand) will pick up
 * the outbox record and publish it to RabbitMQ.
 */
class CreateOrderHandler
{
    public function handle(CreateOrderCommand $command): Order
    {
        return DB::transaction(function () use ($command) {
            // 1. Create the order
            $order = Order::create([
                'product_id' => $command->productId,
                'quantity'   => $command->quantity,
                'status'     => OrderStatus::Pending,
            ]);

            // 2. Build the event payload with a STABLE event ID
            $payload = OrderCreated::payload(
                orderId:   $order->id,
                productId: $order->product_id,
                quantity:  $order->quantity,
            );

            // 3. Write to outbox in the SAME transaction
            OutboxMessage::create([
                'event_id'    => $payload['event_id'],
                'event_name'  => 'order.created',
                'exchange'    => 'orders_exchange',
                'routing_key' => 'order.created',
                'payload'     => $payload,
            ]);

            Log::info('Order created with outbox event', [
                'order_id' => $order->id,
                'event_id' => $payload['event_id'],
            ]);

            return $order;
        });
    }
}
