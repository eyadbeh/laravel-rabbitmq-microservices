<?php

namespace Tests\Unit\Application\Commands;

use App\Application\Commands\ReserveStock\ReserveStockCommand;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

class ReserveStockCommandTest extends TestCase
{
    #[Test]
    public function it_carries_all_required_fields(): void
    {
        $command = new ReserveStockCommand(
            orderId: 123,
            productId: 50,
            quantity: 2,
            eventId: 'evt_ord_crt_123_abc',
            correlationId: 'evt_ord_crt_123_abc',
        );

        $this->assertSame(123, $command->orderId);
        $this->assertSame(50, $command->productId);
        $this->assertSame(2, $command->quantity);
        $this->assertSame('evt_ord_crt_123_abc', $command->eventId);
        $this->assertSame('evt_ord_crt_123_abc', $command->correlationId);
    }

    #[Test]
    public function it_is_readonly_and_immutable(): void
    {
        $command = new ReserveStockCommand(
            orderId: 1,
            productId: 1,
            quantity: 1,
            eventId: 'test',
            correlationId: 'test',
        );

        $reflection = new \ReflectionClass($command);
        $this->assertTrue($reflection->isReadOnly());
    }

    #[Test]
    public function event_id_and_correlation_id_can_differ(): void
    {
        $command = new ReserveStockCommand(
            orderId: 10,
            productId: 20,
            quantity: 5,
            eventId: 'evt_ord_crt_10_original',
            correlationId: 'correlation_xyz',
        );

        $this->assertNotSame($command->eventId, $command->correlationId);
    }
}
