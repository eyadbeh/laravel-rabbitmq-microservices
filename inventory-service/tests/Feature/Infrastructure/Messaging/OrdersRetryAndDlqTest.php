<?php

namespace Tests\Feature\Infrastructure\Messaging;

use App\Application\Commands\ReserveStock\ReserveStockCommand;
use App\Application\Commands\ReserveStock\ReserveStockHandler;
use App\Domain\Inventory\Models\Inventory;
use App\Infrastructure\Messaging\RabbitMQConnection;
use App\Infrastructure\Messaging\RabbitMQPublisher;
use App\Infrastructure\Persistence\EventIdempotency;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Redis;
use PhpAmqpLib\Wire\AMQPTable;
use Tests\TestCase;

/**
 * Integration tests verifying controlled retry (TTL retry queue + x-retry-count)
 * and Dead Letter Queue handling in Inventory Service.
 */
class OrdersRetryAndDlqTest extends TestCase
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
        $this->purgeAllOrderQueues();
    }

    protected function tearDown(): void
    {
        $this->publisher->close();
        $this->purgeAllOrderQueues();
        $this->connection->disconnect();

        foreach ($this->eventIds as $eventId) {
            try {
                Redis::del("inventory-svc:processed:{$eventId}");
            } catch (\Throwable) {
            }
        }

        parent::tearDown();
    }

    public function test_transient_failure_retries_3_times_then_routes_to_orders_dlq(): void
    {
        $attempts = 0;

        $failingHandler = new class($attempts) extends ReserveStockHandler {
            public function __construct(private int &$attempts)
            {
                parent::__construct(new EventIdempotency('inventory-svc'));
            }

            public function handle(ReserveStockCommand $command): array
            {
                $this->attempts++;
                throw new \RuntimeException("Simulated transient DB timeout (attempt {$this->attempts})");
            }
        };

        $this->app->instance(ReserveStockHandler::class, $failingHandler);

        $eventId = 'evt_ord_crt_retry_fail_' . uniqid();
        $this->eventIds[] = $eventId;

        $this->publisher->publish('orders_exchange', 'order.created', [
            'event_id'    => $eventId,
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => ['order_id' => 501, 'product_id' => 50, 'quantity' => 2],
        ]);

        // Initial delivery + 3 retries = 4 deliveries before DLQ
        $this->artisan('orders:consume --max-messages=4 --max-retries=3 --retry-delay=50')
             ->assertExitCode(0);

        $this->assertSame(4, $attempts, 'Must attempt 1 initial + 3 retries (never infinite loop)');

        // Give broker brief moment to route NACKed message to DLQ
        usleep(100_000);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('orders_queue'));
        $this->assertNull($channel->basic_get('orders_retry_queue'));

        $dlqMsg = $channel->basic_get('orders_dlq');
        $this->assertNotNull($dlqMsg, 'Exhausted message must arrive in orders_dlq');

        $decoded = json_decode($dlqMsg->getBody(), true);
        $this->assertSame($eventId, $decoded['event_id']);

        $props = $dlqMsg->get_properties();
        $this->assertInstanceOf(AMQPTable::class, $props['application_headers'] ?? null);
        $headers = $props['application_headers']->getNativeData();

        $this->assertSame(3, $headers['x-retry-count']);
        $this->assertStringContainsString('Simulated transient DB timeout', $headers['x-last-error']);
        $this->assertArrayHasKey('x-first-failed-at', $headers);

        $channel->basic_ack($dlqMsg->getDeliveryTag());
        $channel->close();
    }

    public function test_transient_failure_recovers_on_retry_without_duplication(): void
    {
        Inventory::create(['product_id' => 50, 'available_quantity' => 100]);

        $attempts = 0;
        $realHandler = new ReserveStockHandler(new EventIdempotency('inventory-svc'));

        $flakyHandler = new class($attempts, $realHandler) extends ReserveStockHandler {
            public function __construct(
                private int                 &$attempts,
                private ReserveStockHandler  $realHandler,
            ) {
                parent::__construct(new EventIdempotency('inventory-svc'));
            }

            public function handle(ReserveStockCommand $command): array
            {
                $this->attempts++;
                if ($this->attempts < 3) {
                    throw new \RuntimeException("Transient DB blip on attempt {$this->attempts}");
                }

                return $this->realHandler->handle($command);
            }
        };

        $this->app->instance(ReserveStockHandler::class, $flakyHandler);

        $eventId = 'evt_ord_crt_retry_ok_' . uniqid();
        $this->eventIds[] = $eventId;

        $this->publisher->publish('orders_exchange', 'order.created', [
            'event_id'    => $eventId,
            'event'       => 'order.created',
            'occurred_at' => now()->toISOString(),
            'version'     => 1,
            'data'        => ['order_id' => 502, 'product_id' => 50, 'quantity' => 6],
        ]);

        // Fails attempts 1 & 2, succeeds on attempt 3
        $this->artisan('orders:consume --max-messages=3 --max-retries=3 --retry-delay=50')
             ->assertExitCode(0);

        $this->assertSame(3, $attempts);
        $this->assertDatabaseHas('inventories', ['product_id' => 50, 'available_quantity' => 94]);
        $this->assertDatabaseHas('processed_messages', ['event_id' => $eventId]);
        $this->assertDatabaseHas('outbox_messages', ['event_name' => 'inventory.reserved']);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('orders_queue'));
        $this->assertNull($channel->basic_get('orders_retry_queue'));
        $this->assertNull($channel->basic_get('orders_dlq'));
        $channel->close();
    }

    public function test_permanent_validation_failure_skips_retries_and_routes_directly_to_dlq(): void
    {
        $attempts = 0;

        $spyHandler = new class($attempts) extends ReserveStockHandler {
            public function __construct(private int &$attempts)
            {
                parent::__construct(new EventIdempotency('inventory-svc'));
            }

            public function handle(ReserveStockCommand $command): array
            {
                $this->attempts++;
                return parent::handle($command);
            }
        };

        $this->app->instance(ReserveStockHandler::class, $spyHandler);

        $this->publisher->publish('orders_exchange', 'order.created', [
            'event_id' => 'evt_invalid_perm_' . uniqid(),
            'event'    => 'order.created',
            'version'  => 1,
            'data'     => ['order_id' => 503, 'product_id' => 50, 'quantity' => 0], // invalid quantity=0
        ]);

        // Only 1 delivery — must NOT retry permanent payload failures
        $this->artisan('orders:consume --max-messages=1 --max-retries=3 --retry-delay=50')
             ->assertExitCode(0);

        usleep(100_000);

        $this->assertSame(0, $attempts);

        $channel = $this->connection->get()->channel();
        $this->assertNull($channel->basic_get('orders_queue'));
        $this->assertNull($channel->basic_get('orders_retry_queue'));

        $dlqMsg = $channel->basic_get('orders_dlq');
        $this->assertNotNull($dlqMsg, 'Invalid payload must move immediately to orders_dlq without retries');
        $channel->basic_ack($dlqMsg->getDeliveryTag());
        $channel->close();
    }

    private function purgeAllOrderQueues(): void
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
