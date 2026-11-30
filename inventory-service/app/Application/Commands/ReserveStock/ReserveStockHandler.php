<?php

namespace App\Application\Commands\ReserveStock;

use App\Application\Events\InventoryRejected;
use App\Application\Events\InventoryReserved;
use App\Domain\Inventory\Models\Inventory;
use App\Infrastructure\Persistence\EventIdempotency;
use App\Infrastructure\Persistence\OutboxMessage;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;

/**
 * Handles stock reservation for an incoming OrderCreated event.
 *
 * Guarantees:
 * - Two-layer idempotency: Redis fast lookup + DB processed_messages UNIQUE constraint.
 * - Concurrency protection: DB transaction + SELECT ... FOR UPDATE + atomic conditional decrement.
 * - Transactional Outbox: InventoryReserved / InventoryRejected is stored in the SAME DB
 *   transaction as stock modification and ProcessedMessage registration.
 */
class ReserveStockHandler
{
    private readonly EventIdempotency $idempotency;

    public function __construct(?EventIdempotency $idempotency = null)
    {
        $this->idempotency = $idempotency ?? new EventIdempotency('inventory-svc');
    }

    /**
     * @return array{
     *     success: bool,
     *     duplicate?: bool,
     *     reason?: string,
     *     remaining_stock?: int,
     *     available?: int,
     *     outbox_event_id?: string
     * }
     */
    public function handle(ReserveStockCommand $command): array
    {
        if ($command->quantity <= 0) {
            throw new \InvalidArgumentException('Quantity must be greater than zero.');
        }

        // Layer 1 + Layer 2 pre-check: fast exit if already committed
        if ($this->idempotency->isAlreadyProcessed($command->eventId)) {
            Log::info('ReserveStockHandler: Duplicate event skipped', [
                'event_id' => $command->eventId,
                'order_id' => $command->orderId,
            ]);

            return [
                'success'   => true,
                'duplicate' => true,
            ];
        }

        try {
            $result = DB::transaction(fn () => $this->executeReservationTransaction($command));
        } catch (\Throwable $e) {
            // Concurrent worker already committed this same event_id
            if ($this->idempotency->isDuplicateViolation($e, $command->eventId)) {
                Log::warning('ReserveStockHandler: Concurrent duplicate blocked by DB unique constraint', [
                    'event_id' => $command->eventId,
                    'order_id' => $command->orderId,
                ]);

                $this->idempotency->markInRedis($command->eventId);

                return [
                    'success'   => true,
                    'duplicate' => true,
                ];
            }

            throw $e;
        }

        // Only cache in Redis AFTER the database transaction has committed
        $this->idempotency->markInRedis($command->eventId);

        return $result;
    }

    private function executeReservationTransaction(ReserveStockCommand $command): array
    {
        // 1. Register incoming event in processed_messages (UNIQUE constraint guards concurrency)
        $this->idempotency->recordInTransaction($command->eventId, 'order.created');

        // 2. Lock product row for update
        $inventory = Inventory::where('product_id', $command->productId)
            ->lockForUpdate()
            ->first();

        if (! $inventory) {
            Log::warning('Stock reservation failed: product not found', [
                'order_id'   => $command->orderId,
                'product_id' => $command->productId,
                'event_id'   => $command->eventId,
            ]);

            return $this->recordRejectedOutbox($command, 'product_not_found');
        }

        if ($inventory->available_quantity < $command->quantity) {
            Log::warning('Stock reservation failed: insufficient stock', [
                'order_id'   => $command->orderId,
                'product_id' => $command->productId,
                'requested'  => $command->quantity,
                'available'  => $inventory->available_quantity,
                'event_id'   => $command->eventId,
            ]);

            return $this->recordRejectedOutbox(
                command:   $command,
                reason:    'insufficient_stock',
                available: $inventory->available_quantity,
            );
        }

        // 3. Atomic conditional decrement ensures available_quantity can never become negative
        $affected = Inventory::where('id', $inventory->id)
            ->where('available_quantity', '>=', $command->quantity)
            ->decrement('available_quantity', $command->quantity, ['updated_at' => now()]);

        if ($affected === 0) {
            $currentAvailable = (int) Inventory::where('id', $inventory->id)->value('available_quantity');

            return $this->recordRejectedOutbox(
                command:   $command,
                reason:    'insufficient_stock',
                available: $currentAvailable,
            );
        }

        $remainingStock = (int) Inventory::where('id', $inventory->id)->value('available_quantity');

        // 4. Write InventoryReserved event to outbox in the SAME transaction
        $payload = InventoryReserved::payload(
            orderId:          $command->orderId,
            productId:        $command->productId,
            quantityReserved: $command->quantity,
            remainingStock:   $remainingStock,
            correlationId:    $command->correlationId,
        );

        OutboxMessage::create([
            'event_id'    => $payload['event_id'],
            'event_name'  => 'inventory.reserved',
            'exchange'    => 'inventory_events_exchange',
            'routing_key' => 'inventory.reserved',
            'payload'     => $payload,
        ]);

        Log::info('Stock reserved successfully with outbox event', [
            'order_id'          => $command->orderId,
            'product_id'        => $command->productId,
            'quantity_reserved' => $command->quantity,
            'remaining_stock'   => $remainingStock,
            'event_id'          => $command->eventId,
            'outbox_event_id'   => $payload['event_id'],
        ]);

        return [
            'success'         => true,
            'duplicate'       => false,
            'remaining_stock' => $remainingStock,
            'outbox_event_id' => $payload['event_id'],
        ];
    }

    private function recordRejectedOutbox(
        ReserveStockCommand $command,
        string $reason,
        ?int $available = null,
    ): array {
        $payload = InventoryRejected::payload(
            orderId:           $command->orderId,
            productId:         $command->productId,
            quantityRequested: $command->quantity,
            reason:            $reason,
            correlationId:     $command->correlationId,
        );

        OutboxMessage::create([
            'event_id'    => $payload['event_id'],
            'event_name'  => 'inventory.rejected',
            'exchange'    => 'inventory_events_exchange',
            'routing_key' => 'inventory.rejected',
            'payload'     => $payload,
        ]);

        $response = [
            'success'         => false,
            'duplicate'       => false,
            'reason'          => $reason,
            'outbox_event_id' => $payload['event_id'],
        ];

        if ($available !== null) {
            $response['available'] = $available;
        }

        return $response;
    }
}
