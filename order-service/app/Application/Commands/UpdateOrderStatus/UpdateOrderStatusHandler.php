<?php

namespace App\Application\Commands\UpdateOrderStatus;

use App\Domain\Orders\Enums\OrderStatus;
use App\Domain\Orders\Models\Order;
use App\Infrastructure\Persistence\EventIdempotency;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;

/**
 * Handles order status updates triggered by inventory result events.
 *
 * Guarantees:
 * - Two-layer idempotency: Redis fast lookup + DB processed_messages UNIQUE constraint.
 * - Transactional atomicity: processed_messages insert and order status update
 *   are committed in the same DB transaction.
 * - Concurrency & state protection: locks the order row with SELECT ... FOR UPDATE
 *   and validates allowed state transitions (pending → confirmed / rejected only).
 */
class UpdateOrderStatusHandler
{
    private readonly EventIdempotency $idempotency;

    public function __construct(?EventIdempotency $idempotency = null)
    {
        $this->idempotency = $idempotency ?? new EventIdempotency('order-svc');
    }

    public function handle(UpdateOrderStatusCommand $command): Order
    {
        // Fast idempotency check (Redis verified against authoritative DB)
        if ($this->idempotency->isAlreadyProcessed($command->eventId)) {
            Log::info('UpdateOrderStatusHandler: Duplicate inventory result event skipped', [
                'event_id' => $command->eventId,
                'order_id' => $command->orderId,
            ]);

            return Order::findOrFail($command->orderId);
        }

        $eventName = $command->newStatus === OrderStatus::Confirmed
            ? 'inventory.reserved'
            : 'inventory.rejected';

        try {
            $order = DB::transaction(function () use ($command, $eventName) {
                // 1. Register incoming event in processed_messages atomically
                $this->idempotency->recordInTransaction($command->eventId, $eventName);

                // 2. Lock the order row and validate state transition
                $order = Order::where('id', $command->orderId)
                    ->lockForUpdate()
                    ->firstOrFail();

                if (! $order->canTransitionTo($command->newStatus)) {
                    Log::warning('Invalid order status transition attempted', [
                        'order_id'         => $command->orderId,
                        'current_status'   => $order->status->value,
                        'attempted_status' => $command->newStatus->value,
                        'event_id'         => $command->eventId,
                    ]);

                    throw new \DomainException(
                        "Cannot transition order #{$command->orderId} from "
                        . "'{$order->status->value}' to '{$command->newStatus->value}'."
                    );
                }

                // 3. Apply the status transition
                $order->update([
                    'status'        => $command->newStatus,
                    'status_reason' => $command->reason,
                ]);

                Log::info('Order status updated atomically with idempotency record', [
                    'order_id'   => $order->id,
                    'new_status' => $command->newStatus->value,
                    'reason'     => $command->reason,
                    'event_id'   => $command->eventId,
                ]);

                return $order->fresh();
            });
        } catch (\Throwable $e) {
            // Concurrent duplicate event blocked by DB UNIQUE constraint
            if ($this->idempotency->isDuplicateViolation($e, $command->eventId)) {
                Log::warning('UpdateOrderStatusHandler: Concurrent duplicate blocked by DB unique constraint', [
                    'event_id' => $command->eventId,
                    'order_id' => $command->orderId,
                ]);

                $this->idempotency->markInRedis($command->eventId);

                return Order::findOrFail($command->orderId);
            }

            throw $e;
        }

        // Cache in Redis only AFTER the DB transaction has committed
        $this->idempotency->markInRedis($command->eventId);

        return $order;
    }
}
