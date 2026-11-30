<?php

namespace Tests\Feature\Http\Controllers;

use App\Domain\Orders\Enums\OrderStatus;
use App\Domain\Orders\Models\Order;
use App\Infrastructure\Persistence\OutboxMessage;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Tests\TestCase;

/**
 * Feature tests for OrderController API endpoints.
 */
class OrderControllerTest extends TestCase
{
    use RefreshDatabase;

    // ─────────────────────────────────────
    // POST /api/orders
    // ─────────────────────────────────────

    public function test_store_creates_order_and_returns_202(): void
    {
        $response = $this->postJson('/api/orders', [
            'product_id' => 50,
            'quantity'   => 2,
        ]);

        $response->assertStatus(202)
                 ->assertJsonStructure(['order_id', 'status', 'message'])
                 ->assertJson([
                     'status'  => 'pending',
                     'message' => 'Order accepted for processing.',
                 ]);

        $this->assertDatabaseHas('orders', [
            'id'         => $response->json('order_id'),
            'product_id' => 50,
            'quantity'   => 2,
            'status'     => 'pending',
        ]);
    }

    public function test_store_creates_outbox_record_atomically(): void
    {
        $response = $this->postJson('/api/orders', [
            'product_id' => 50,
            'quantity'   => 3,
        ]);

        $response->assertStatus(202);

        $orderId = $response->json('order_id');

        // Outbox record should exist
        $this->assertDatabaseHas('outbox_messages', [
            'event_name'  => 'order.created',
            'exchange'    => 'orders_exchange',
            'routing_key' => 'order.created',
            'published'   => false,
        ]);

        // Verify the outbox payload contains the correct order data
        $outbox = OutboxMessage::first();
        $this->assertSame($orderId, $outbox->payload['data']['order_id']);
        $this->assertSame(50, $outbox->payload['data']['product_id']);
        $this->assertSame(3, $outbox->payload['data']['quantity']);
        $this->assertSame('order.created', $outbox->payload['event']);
        $this->assertNotEmpty($outbox->event_id);
    }

    public function test_store_generates_stable_event_id(): void
    {
        $response = $this->postJson('/api/orders', [
            'product_id' => 51,
            'quantity'   => 1,
        ]);

        $orderId = $response->json('order_id');
        $outbox = OutboxMessage::first();

        // Event ID should follow the format evt_ord_crt_{order_id}_{suffix}
        $this->assertStringStartsWith("evt_ord_crt_{$orderId}_", $outbox->event_id);

        // The event_id in the outbox record and in the payload must match
        $this->assertSame($outbox->event_id, $outbox->payload['event_id']);
    }

    public function test_store_validates_product_id_required(): void
    {
        $response = $this->postJson('/api/orders', [
            'quantity' => 2,
        ]);

        $response->assertStatus(422)
                 ->assertJsonValidationErrors(['product_id']);
    }

    public function test_store_validates_quantity_required(): void
    {
        $response = $this->postJson('/api/orders', [
            'product_id' => 50,
        ]);

        $response->assertStatus(422)
                 ->assertJsonValidationErrors(['quantity']);
    }

    public function test_store_validates_quantity_minimum(): void
    {
        $response = $this->postJson('/api/orders', [
            'product_id' => 50,
            'quantity'   => 0,
        ]);

        $response->assertStatus(422)
                 ->assertJsonValidationErrors(['quantity']);
    }

    public function test_store_validates_product_id_must_be_integer(): void
    {
        $response = $this->postJson('/api/orders', [
            'product_id' => 'abc',
            'quantity'   => 2,
        ]);

        $response->assertStatus(422)
                 ->assertJsonValidationErrors(['product_id']);
    }

    // ─────────────────────────────────────
    // GET /api/orders
    // ─────────────────────────────────────

    public function test_index_returns_paginated_orders(): void
    {
        Order::create(['product_id' => 50, 'quantity' => 1, 'status' => OrderStatus::Pending]);
        Order::create(['product_id' => 51, 'quantity' => 2, 'status' => OrderStatus::Confirmed]);
        Order::create(['product_id' => 52, 'quantity' => 3, 'status' => OrderStatus::Rejected]);

        $response = $this->getJson('/api/orders?per_page=2');

        $response->assertStatus(200)
                 ->assertJsonStructure([
                     'data',
                     'current_page',
                     'total',
                 ])
                 ->assertJsonCount(2, 'data')
                 ->assertJson(['total' => 3]);
    }

    public function test_index_returns_empty_when_no_orders(): void
    {
        $response = $this->getJson('/api/orders');

        $response->assertStatus(200)
                 ->assertJson(['total' => 0]);
    }

    // ─────────────────────────────────────
    // GET /api/orders/{id}
    // ─────────────────────────────────────

    public function test_show_returns_order_details(): void
    {
        $order = Order::create([
            'product_id' => 50,
            'quantity'   => 5,
            'status'     => OrderStatus::Pending,
        ]);

        $response = $this->getJson("/api/orders/{$order->id}");

        $response->assertStatus(200)
                 ->assertJson([
                     'id'         => $order->id,
                     'product_id' => 50,
                     'quantity'   => 5,
                     'status'     => 'pending',
                 ])
                 ->assertJsonStructure([
                     'id', 'product_id', 'quantity', 'status',
                     'status_reason', 'created_at', 'updated_at',
                 ]);
    }

    public function test_show_returns_404_for_missing_order(): void
    {
        $response = $this->getJson('/api/orders/99999');

        $response->assertStatus(404);
    }

    // ─────────────────────────────────────
    // GET /api/orders/{id}/status
    // ─────────────────────────────────────

    public function test_status_returns_order_id_and_status(): void
    {
        $order = Order::create([
            'product_id' => 51,
            'quantity'   => 1,
            'status'     => OrderStatus::Confirmed,
        ]);

        $response = $this->getJson("/api/orders/{$order->id}/status");

        $response->assertStatus(200)
                 ->assertJson([
                     'order_id' => $order->id,
                     'status'   => 'confirmed',
                 ]);
    }

    public function test_status_returns_404_for_missing_order(): void
    {
        $response = $this->getJson('/api/orders/99999/status');

        $response->assertStatus(404);
    }
}
