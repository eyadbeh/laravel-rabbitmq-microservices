<?php

namespace Tests\Unit\Application\Commands;

use App\Application\Commands\UpdateOrderStatus\UpdateOrderStatusCommand;
use App\Domain\Orders\Enums\OrderStatus;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

class UpdateOrderStatusCommandTest extends TestCase
{
    #[Test]
    public function it_carries_order_id_new_status_and_event_id(): void
    {
        $command = new UpdateOrderStatusCommand(
            orderId: 123,
            newStatus: OrderStatus::Confirmed,
            eventId: 'evt_inv_res_123_abc',
        );

        $this->assertSame(123, $command->orderId);
        $this->assertSame(OrderStatus::Confirmed, $command->newStatus);
        $this->assertSame('evt_inv_res_123_abc', $command->eventId);
        $this->assertNull($command->reason);
    }

    #[Test]
    public function it_carries_optional_reason_for_rejection(): void
    {
        $command = new UpdateOrderStatusCommand(
            orderId: 456,
            newStatus: OrderStatus::Rejected,
            eventId: 'evt_inv_rej_456_def',
            reason: 'insufficient_stock',
        );

        $this->assertSame(OrderStatus::Rejected, $command->newStatus);
        $this->assertSame('insufficient_stock', $command->reason);
    }

    #[Test]
    public function it_is_readonly(): void
    {
        $command = new UpdateOrderStatusCommand(
            orderId: 1,
            newStatus: OrderStatus::Confirmed,
            eventId: 'test',
        );

        $reflection = new \ReflectionClass($command);
        $this->assertTrue($reflection->isReadOnly());
    }
}
