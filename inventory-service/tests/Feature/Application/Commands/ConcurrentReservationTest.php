<?php

namespace Tests\Feature\Application\Commands;

use App\Application\Commands\ReserveStock\ReserveStockCommand;
use App\Application\Commands\ReserveStock\ReserveStockHandler;
use App\Domain\Inventory\Models\Inventory;
use App\Infrastructure\Persistence\OutboxMessage;
use App\Models\ProcessedMessage;
use Illuminate\Foundation\Testing\DatabaseMigrations;
use Illuminate\Support\Facades\Concurrency;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use Tests\TestCase;

/**
 * Races real worker processes for the same stock.
 *
 * SQLite ignores SELECT ... FOR UPDATE and an in-memory database is invisible
 * to other processes, so this test only runs on MySQL (see the root README).
 */
class ConcurrentReservationTest extends TestCase
{
    use DatabaseMigrations;

    private const PRODUCT_ID = 700;

    private const STOCK = 10;

    private const WORKERS = 6;

    private const ORDERS_PER_WORKER = 10;

    private string $run;

    protected function setUp(): void
    {
        if (getenv('DB_CONNECTION') !== 'mysql') {
            $this->markTestSkipped('Needs MySQL.');
        }

        parent::setUp();

        $this->run = uniqid('race_');
    }

    protected function tearDown(): void
    {
        if (isset($this->run)) {
            foreach (range(1, self::WORKERS * self::ORDERS_PER_WORKER) as $order) {
                Redis::del("inventory-svc:processed:{$this->run}_{$order}");
            }
        }

        parent::tearDown();
    }

    public function test_parallel_workers_never_oversell_or_process_an_event_twice(): void
    {
        $this->assertSame('mysql', DB::getDriverName());
        Inventory::create(['product_id' => self::PRODUCT_ID, 'available_quantity' => self::STOCK]);

        $run = $this->run;
        $startAt = microtime(true) + 2;

        $tasks = [];

        for ($worker = 0; $worker < self::WORKERS; $worker++) {
            $tasks[] = static fn () => self::reserveInWorker($run, $worker, $startAt);
        }

        Concurrency::driver('process')->run($tasks);

        $orders = self::WORKERS * self::ORDERS_PER_WORKER;

        $this->assertSame(0, Inventory::where('product_id', self::PRODUCT_ID)->value('available_quantity'));
        $this->assertSame(self::STOCK, OutboxMessage::where('event_name', 'inventory.reserved')->count());
        $this->assertSame($orders - self::STOCK, OutboxMessage::where('event_name', 'inventory.rejected')->count());
        $this->assertSame($orders, ProcessedMessage::count());
    }

    /**
     * Delivers every event twice, the way RabbitMQ may after a lost acknowledgement.
     */
    public static function reserveInWorker(string $run, int $worker, float $startAt): bool
    {
        $handler = app(ReserveStockHandler::class);

        // Wait for the other processes to boot, so they really compete
        usleep((int) max(0, ($startAt - microtime(true)) * 1_000_000));

        foreach (range(1, self::ORDERS_PER_WORKER) as $number) {
            $order = $worker * self::ORDERS_PER_WORKER + $number;
            $command = new ReserveStockCommand(
                orderId: $order,
                productId: self::PRODUCT_ID,
                quantity: 1,
                eventId: "{$run}_{$order}",
                correlationId: "{$run}_{$order}",
            );

            $handler->handle($command);
            $handler->handle($command);
        }

        return true;
    }
}
