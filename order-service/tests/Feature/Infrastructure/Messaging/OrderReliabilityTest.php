<?php

namespace Tests\Feature\Infrastructure\Messaging;

use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusCommand;
use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusHandler;
use App\Domain\Orders\Enums\OrderStatus;
use App\Domain\Orders\Models\Order;
use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Messaging\RabbitMQPublisher;
use App\Infrastructure\Persistence\EventIdempotency;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Redis;
use PhpAmqpLib\Message\AMQPMessage;
use Tests\TestCase;

/**
 * Reliability integration tests covering Section 17 scenarios in Order Service:
 * - Test 5: Failure during order status update rolls back and recovers on RabbitMQ retry.
 * - Test 6: Crash after DB commit before ACK triggers redelivery & idempotent ACK.
 */
class OrderReliabilityTest extends TestCase
{
    use RefreshDatabase;

    private RabbitMQConnection $connection;
    private RabbitMQPublisher $publisher;

    /** @var string[] */
    private array $eventIds = [];

    protected function setUp(): void
    {
        parent::setUp();

        $this->artisan('rabbitmq:setup')->assertExitCode(0);
        $this->connection = RabbitMQConnection::fromConfig();
        $this->publisher = new RabbitMQPublisher($this->connection);
        $this->purgeAll();
    }

    protected function tearDown(): void
    {
        Order::flushEventListeners();
        $this->publisher->close();
        $this->purgeAll();
        $this->connection->disconnect();

        foreach ($this->eventIds as $eventId) {
            try {
                Redis::del("order-svc:processed:{$eventId}");
            } catch (\Throwable) {
            }
        }

        parent::tearDown();
    }

    /**
     * Section 17 - Test 5: Failure during status update rolls back processed_messages
     * and recovers cleanly on retry.
     */
    public function test_failure_during_status_update_rolls_back_and_recovers_on_retry(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 3, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_res_txfail_' . uniqid();
        $this->eventIds[] = $eventId;

        $shouldFailOnce = true;

        Order::updating(function () use (&$shouldFailOnce) {
            if ($shouldFailOnce) {
                $shouldFailOnce = false;
                throw new \RuntimeException('Simulated DB lock lost during order update');
            }
        });

        $this->publisher->publish('inventory_events_exchange', 'inventory.reserved', [
            'event_id'    => $eventId,
            'event'       => 'inventory.reserved',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'          => $order->id,
                'product_id'        => 50,
                'quantity_reserved' => 3,
                'remaining_stock'   => 97,
            ],
        ]);

        // Attempt 1 fails mid-transaction (rolls back) → retries → Attempt 2 succeeds
        $this->artisan('orders:consume-results --max-messages=2 --max-retries=3 --retry-delay=50')
             ->assertExitCode(0);

        $this->assertFalse($shouldFailOnce);
        $this->assertDatabaseHas('orders', ['id' => $order->id, 'status' => 'confirmed']);
        $this->assertDatabaseCount('processed_messages', 1);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('inventory_results_queue'));
        $this->assertNull($channel->basic_get('inventory_events_dlq'));
        $channel->close();
    }

    /**
     * Section 17 - Test 6 (Order Service): Crash after DB commit before ACK.
     *
     * Note: If idempotency did NOT execute before state transition validation,
     * redelivering this event for an already-confirmed order would mistakenly raise DomainException.
     */
    public function test_crash_after_db_commit_before_ack_redelivers_and_acknowledges_idempotently(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 3, 'status' => OrderStatus::Pending]);
        $eventId = 'evt_inv_res_crash_' . uniqid();
        $this->eventIds[] = $eventId;

        $this->publisher->publish('inventory_events_exchange', 'inventory.reserved', [
            'event_id'    => $eventId,
            'event'       => 'inventory.reserved',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'          => $order->id,
                'product_id'        => 50,
                'quantity_reserved' => 3,
                'remaining_stock'   => 97,
            ],
        ]);

        $crashConn = RabbitMQConnection::fromConfig();
        $crashChannel = $crashConn->get()->channel();
        $crashChannel->basic_qos(0, 1, false);

        $handler = new UpdateOrderStatusHandler(new EventIdempotency('order-svc'));
        $receivedRedeliveredOnFirst = null;

        $crashChannel->basic_consume('inventory_results_queue', 'crash-order-worker', false, false, false, false,
            function (AMQPMessage $msg) use ($handler, &$receivedRedeliveredOnFirst): void {
                $receivedRedeliveredOnFirst = $msg->isRedelivered();
                $payload = json_decode($msg->getBody(), true, 512, JSON_THROW_ON_ERROR);

                $handler->handle(new UpdateOrderStatusCommand(
                    orderId:   $payload['data']['order_id'],
                    newStatus: OrderStatus::Confirmed,
                    eventId:   $payload['event_id'],
                ));

                // Crash BEFORE $msg->ack()
                throw new \RuntimeException('Simulated crash before ACK in order-service');
            }
        );

        try {
            $crashChannel->wait(null, false, 5);
            $this->fail('Expected simulated crash exception');
        } catch (\RuntimeException $e) {
            $this->assertSame('Simulated crash before ACK in order-service', $e->getMessage());
        }

        $crashConn->disconnect();

        $this->assertFalse($receivedRedeliveredOnFirst);
        $this->assertDatabaseHas('orders', ['id' => $order->id, 'status' => 'confirmed']);
        $this->assertDatabaseCount('processed_messages', 1);

        // Verify RabbitMQ requeued with redelivered=true
        $peekChannel = $this->connection->get()->channel();
        $redeliveredMsg = $peekChannel->basic_get('inventory_results_queue');
        $this->assertNotNull($redeliveredMsg);
        $this->assertTrue($redeliveredMsg->isRedelivered());
        $peekChannel->basic_nack($redeliveredMsg->getDeliveryTag(), false, true);
        $peekChannel->close();

        // Worker #2 recovers, detects duplicate, and ACKs cleanly without DomainException
        $this->artisan('orders:consume-results --max-messages=1')
             ->assertExitCode(0);

        $this->assertDatabaseHas('orders', ['id' => $order->id, 'status' => 'confirmed']);
        $this->assertDatabaseCount('processed_messages', 1);

        $checkChannel = $this->connection->get()->channel();
        $this->assertNull($checkChannel->basic_get('inventory_results_queue'));
        $this->assertNull($checkChannel->basic_get('inventory_events_dlq'));
        $checkChannel->close();
    }

    private function purgeAll(): void
    {
        try {
            $channel = $this->connection->get()->channel();
            $channel->queue_purge('inventory_results_queue');
            $channel->queue_purge('inventory_retry_queue');
            $channel->queue_purge('inventory_events_dlq');
            $channel->close();
        } catch (\Throwable) {
        }
    }
}
