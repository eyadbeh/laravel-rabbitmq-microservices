<?php

namespace Tests\Unit\Application\Commands;

use App\Application\Commands\CreateOrder\CreateOrderCommand;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

class CreateOrderCommandTest extends TestCase
{
    #[Test]
    public function it_carries_product_id_and_quantity(): void
    {
        $command = new CreateOrderCommand(productId: 50, quantity: 2);

        $this->assertSame(50, $command->productId);
        $this->assertSame(2, $command->quantity);
    }

    #[Test]
    public function it_is_readonly_and_immutable(): void
    {
        $command = new CreateOrderCommand(productId: 10, quantity: 5);

        $reflection = new \ReflectionClass($command);
        $this->assertTrue($reflection->isReadOnly());
    }

    #[Test]
    public function it_accepts_different_valid_values(): void
    {
        $command1 = new CreateOrderCommand(productId: 1, quantity: 1);
        $command2 = new CreateOrderCommand(productId: 999, quantity: 100);

        $this->assertSame(1, $command1->productId);
        $this->assertSame(1, $command1->quantity);
        $this->assertSame(999, $command2->productId);
        $this->assertSame(100, $command2->quantity);
    }
}
