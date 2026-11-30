<?php

namespace Tests\Feature\Infrastructure\Messaging;

use App\Application\Commands\ReserveStock\ReserveStockCommand;
use App\Application\Commands\ReserveStock\ReserveStockHandler;
use App\Domain\Inventory\Models\Inventory;
use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Messaging\RabbitMQPublisher;
use App\Infrastructure\Persistence\EventIdempotency;
use App\Infrastructure\Persistence\OutboxMessage;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Redis;
use PhpAmqpLib\Message\AMQPMessage;
use Tests\TestCase;

/**
 * Reliability integration tests covering Section 17 scenarios in Inventory Service:
 * - Test 5: Failure during DB transaction rolls back and recovers safely on RabbitMQ retry.
 * - Test 6: Crash after DB commit before ACK triggers RabbitMQ redelivery & idempotent ACK.
 */
class InventoryReliabilityTest extends TestCase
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
        OutboxMessage::flushEventListeners();
        $this->publisher->close();
        $this->purgeAll();
        $this->connection->disconnect();

        foreach ($this->eventIds as $eventId) {
            try {
                Redis::del("inventory-svc:processed:{$eventId}");
            } catch (\Throwable) {
            }
        }

        parent::tearDown();
    }

    /**
     * Section 17 - Test 5: Failure during processing rolls back DB transaction
     * and recovers cleanly when RabbitMQ retries the message.
     */
    public function test_failure_during_processing_rolls_back_and_recovers_on_retry(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        $eventId = 'evt_ord_crt_txfail_' . uniqid();
        $this->eventIds[] = $eventId;

        $shouldFailOnce = true;

        // Fail mid-transaction on the 1st attempt AFTER decrement, BEFORE commit
        OutboxMessage::creating(function () use (&$shouldFailOnce) {
            if ($shouldFailOnce) {
                $shouldFailOnce = false;
                throw new \RuntimeException('Simulated mid-transaction disk write failure');
            }
        });

        $this->publisher->publish('orders_exchange', 'order.created', [
            'event_id'    => $eventId,
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => ['order_id' => 701, 'product_id' => 50, 'quantity' => 8],
        ]);

        // Attempt 1 fails mid-tx (rolls back) → retry queue (50ms) → Attempt 2 succeeds
        $this->artisan('orders:consume --max-messages=2 --max-retries=3 --retry-delay=50')
             ->assertExitCode(0);

        $this->assertFalse($shouldFailOnce);
        // Stock decremented ONCE (100 - 8 = 92) despite mid-transaction rollback on attempt 1
        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 92]);
        $this->assertDatabaseCount('processed_messages', 1);
        $this->assertDatabaseCount('outbox_messages', 1);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('orders_queue'));
        $this->assertNull($channel->basic_get('orders_dlq'));
        $channel->close();
    }

    /**
     * Section 17 - Test 6: Crash after DB commit but BEFORE sending ACK.
     *
     * Simulates a worker completing ReserveStockHandler (committing inventories,
     * processed_messages, outbox_messages, and Redis), then disconnecting without ACK.
     * RabbitMQ redelivers the message; the next consumer detects the duplicate and ACKs it.
     */
    public function test_crash_after_db_commit_before_ack_redelivers_and_acknowledges_idempotently(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        $eventId = 'evt_ord_crt_crash_' . uniqid();
        $this->eventIds[] = $eventId;

        $this->publisher->publish('orders_exchange', 'order.created', [
            'event_id'    => $eventId,
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => ['order_id' => 702, 'product_id' => 50, 'quantity' => 15],
        ]);

        // Worker #1 consumes with manual ACK, commits DB transaction, then CRASHES before ACK
        $crashConn = RabbitMQConnection::fromConfig();
        $crashChannel = $crashConn->get()->channel();
        $crashChannel->basic_qos(0, 1, false);

        $handler = new ReserveStockHandler(new EventIdempotency('inventory-svc'));
        $receivedRedeliveredOnFirst = null;

        $crashChannel->basic_consume('orders_queue', 'crash-worker', false, false, false, false,
            function (AMQPMessage $msg) use ($handler, &$receivedRedeliveredOnFirst): void {
                $receivedRedeliveredOnFirst = $msg->isRedelivered();
                $payload = json_decode($msg->getBody(), true, 512, JSON_THROW_ON_ERROR);

                $handler->handle(new ReserveStockCommand(
                    orderId:       $payload['data']['order_id'],
                    productId:     $payload['data']['product_id'],
                    quantity:      $payload['data']['quantity'],
                    eventId:       $payload['event_id'],
                    correlationId: $payload['event_id'],
                ));

                // INTENTIONALLY NO $msg->ack() — simulate sudden process crash!
                throw new \RuntimeException('Simulated SIGKILL crash after DB commit before ACK');
            }
        );

        try {
            $crashChannel->wait(null, false, 5);
            $this->fail('Expected simulated crash exception');
        } catch (\RuntimeException $e) {
            $this->assertSame('Simulated SIGKILL crash after DB commit before ACK', $e->getMessage());
        }

        // Disconnect Worker #1 without ACKing — RabbitMQ immediately requeues unacked message
        $crashConn->disconnect();

        $this->assertFalse($receivedRedeliveredOnFirst);
        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 85]);
        $this->assertDatabaseCount('processed_messages', 1);
        $this->assertDatabaseCount('outbox_messages', 1);

        // Verify RabbitMQ marked the redelivered message in orders_queue
        $peekChannel = $this->connection->get()->channel();
        $redeliveredMsg = $peekChannel->basic_get('orders_queue');
        $this->assertNotNull($redeliveredMsg, 'Unacked message must be redelivered by RabbitMQ');
        $this->assertTrue($redeliveredMsg->isRedelivered(), 'Redelivered flag must be true');
        $peekChannel->basic_nack($redeliveredMsg->getDeliveryTag(), false, true);
        $peekChannel->close();

        // Worker #2 recovers, receives redelivered message, detects duplicate, and ACKs without touching stock
        $this->artisan('orders:consume --max-messages=1')
             ->assertExitCode(0);

        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 85]);
        $this->assertDatabaseCount('processed_messages', 1);
        $this->assertDatabaseCount('outbox_messages', 1);

        $checkChannel = $this->connection->get()->channel();
        $this->assertNull($checkChannel->basic_get('orders_queue'), 'Duplicate must be ACKed and removed');
        $this->assertNull($checkChannel->basic_get('orders_dlq'));
        $checkChannel->close();
    }

    private function purgeAll(): void
    {
        try {
            $channel = $this->connection->get()->channel();
            $channel->queue_purge('orders_queue');
            $channel->queue_purge('orders_retry_queue');
            $channel->queue_purge('orders_dlq');
            $channel->close();
        } catch (\Throwable) {
        }
    }
}
