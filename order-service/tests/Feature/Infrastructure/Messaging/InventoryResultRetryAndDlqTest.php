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
use PhpAmqpLib\Wire\AMQPTable;
use Tests\TestCase;

/**
 * Integration tests verifying controlled retry (TTL retry queue + x-retry-count)
 * and Dead Letter Queue handling in Order Service.
 */
class InventoryResultRetryAndDlqTest extends TestCase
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
        $this->purgeAllResultQueues();
    }

    protected function tearDown(): void
    {
        $this->publisher->close();
        $this->purgeAllResultQueues();
        $this->connection->disconnect();

        foreach ($this->eventIds as $eventId) {
            try {
                Redis::del("order-svc:processed:{$eventId}");
            } catch (\Throwable) {
            }
        }

        parent::tearDown();
    }

    public function test_transient_failure_retries_3_times_then_routes_to_inventory_events_dlq(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 2, 'status' => OrderStatus::Pending]);
        $attempts = 0;

        $failingHandler = new class($attempts) extends UpdateOrderStatusHandler {
            public function __construct(private int &$attempts)
            {
                parent::__construct(new EventIdempotency('order-svc'));
            }

            public function handle(UpdateOrderStatusCommand $command): Order
            {
                $this->attempts++;
                throw new \RuntimeException("Simulated MySQL deadlock (attempt {$this->attempts})");
            }
        };

        $this->app->instance(UpdateOrderStatusHandler::class, $failingHandler);

        $eventId = 'evt_inv_res_retry_fail_' . uniqid();
        $this->eventIds[] = $eventId;

        $this->publisher->publish('inventory_events_exchange', 'inventory.reserved', [
            'event_id'    => $eventId,
            'event'       => 'inventory.reserved',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'          => $order->id,
                'product_id'        => 50,
                'quantity_reserved' => 2,
                'remaining_stock'   => 98,
            ],
        ]);

        // Initial attempt + 3 retries = 4 deliveries total
        $this->artisan('orders:consume-results --max-messages=4 --max-retries=3 --retry-delay=50')
             ->assertExitCode(0);

        $this->assertSame(4, $attempts);
        $this->assertDatabaseHas('orders', ['id' => $order->id, 'status' => 'pending']);

        usleep(100_000);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('inventory_results_queue'));
        $this->assertNull($channel->basic_get('inventory_retry_queue'));

        $dlqMsg = $channel->basic_get('inventory_events_dlq');
        $this->assertNotNull($dlqMsg, 'Exhausted result event must arrive in inventory_events_dlq');

        $decoded = json_decode($dlqMsg->getBody(), true);
        $this->assertSame($eventId, $decoded['event_id']);

        $props = $dlqMsg->get_properties();
        $this->assertInstanceOf(AMQPTable::class, $props['application_headers'] ?? null);
        $headers = $props['application_headers']->getNativeData();

        $this->assertSame(3, $headers['x-retry-count']);
        $this->assertStringContainsString('Simulated MySQL deadlock', $headers['x-last-error']);

        $channel->basic_ack($dlqMsg->getDeliveryTag());
        $channel->close();
    }

    public function test_transient_failure_recovers_on_retry_and_updates_order_once(): void
    {
        $order = Order::create(['product_id' => 50, 'quantity' => 2, 'status' => OrderStatus::Pending]);
        $attempts = 0;
        $realHandler = new UpdateOrderStatusHandler(new EventIdempotency('order-svc'));

        $flakyHandler = new class($attempts, $realHandler) extends UpdateOrderStatusHandler {
            public function __construct(
                private int                      &$attempts,
                private UpdateOrderStatusHandler  $realHandler,
            ) {
                parent::__construct(new EventIdempotency('order-svc'));
            }

            public function handle(UpdateOrderStatusCommand $command): Order
            {
                $this->attempts++;
                if ($this->attempts < 3) {
                    throw new \RuntimeException("Transient connection drop on attempt {$this->attempts}");
                }

                return $this->realHandler->handle($command);
            }
        };

        $this->app->instance(UpdateOrderStatusHandler::class, $flakyHandler);

        $eventId = 'evt_inv_res_retry_ok_' . uniqid();
        $this->eventIds[] = $eventId;

        $this->publisher->publish('inventory_events_exchange', 'inventory.reserved', [
            'event_id'    => $eventId,
            'event'       => 'inventory.reserved',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'          => $order->id,
                'product_id'        => 50,
                'quantity_reserved' => 2,
                'remaining_stock'   => 98,
            ],
        ]);

        $this->artisan('orders:consume-results --max-messages=3 --max-retries=3 --retry-delay=50')
             ->assertExitCode(0);

        $this->assertSame(3, $attempts);
        $this->assertDatabaseHas('orders', ['id' => $order->id, 'status' => 'confirmed']);
        $this->assertDatabaseHas('processed_messages', ['event_id' => $eventId]);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('inventory_results_queue'));
        $this->assertNull($channel->basic_get('inventory_retry_queue'));
        $this->assertNull($channel->basic_get('inventory_events_dlq'));
        $channel->close();
    }

    public function test_invalid_state_transition_skips_retries_and_routes_directly_to_dlq(): void
    {
        $rejectedOrder = Order::create([
            'product_id'    => 52,
            'quantity'      => 5,
            'status'        => OrderStatus::Rejected,
            'status_reason' => 'insufficient_stock',
        ]);

        $eventId = 'evt_inv_res_conflict_' . uniqid();

        $this->publisher->publish('inventory_events_exchange', 'inventory.reserved', [
            'event_id'    => $eventId,
            'event'       => 'inventory.reserved',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => [
                'order_id'          => $rejectedOrder->id,
                'product_id'        => 52,
                'quantity_reserved' => 5,
                'remaining_stock'   => 0,
            ],
        ]);

        // Permanent DomainException → routed immediately to DLQ on delivery #1
        $this->artisan('orders:consume-results --max-messages=1 --max-retries=3 --retry-delay=50')
             ->assertExitCode(0);

        usleep(100_000);

        $this->assertDatabaseHas('orders', ['id' => $rejectedOrder->id, 'status' => 'rejected']);
        $this->assertDatabaseCount('processed_messages', 0);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('inventory_results_queue'));
        $this->assertNull($channel->basic_get('inventory_retry_queue'));

        $dlqMsg = $channel->basic_get('inventory_events_dlq');
        $this->assertNotNull($dlqMsg, 'State conflict must go immediately to inventory_events_dlq');
        $channel->basic_ack($dlqMsg->getDeliveryTag());
        $channel->close();
    }

    private function purgeAllResultQueues(): void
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
