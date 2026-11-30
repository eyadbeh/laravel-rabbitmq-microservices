<?php

namespace Tests\Unit\Domain;

use App\Domain\Orders\Enums\OrderStatus;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

class OrderStatusTest extends TestCase
{
    #[Test]
    public function it_has_three_statuses(): void
    {
        $cases = OrderStatus::cases();

        $this->assertCount(3, $cases);
        $this->assertSame('pending', OrderStatus::Pending->value);
        $this->assertSame('confirmed', OrderStatus::Confirmed->value);
        $this->assertSame('rejected', OrderStatus::Rejected->value);
    }

    #[Test]
    public function pending_can_transition_to_confirmed(): void
    {
        $this->assertTrue(
            OrderStatus::Pending->canTransitionTo(OrderStatus::Confirmed)
        );
    }

    #[Test]
    public function pending_can_transition_to_rejected(): void
    {
        $this->assertTrue(
            OrderStatus::Pending->canTransitionTo(OrderStatus::Rejected)
        );
    }

    #[Test]
    #[DataProvider('invalidTransitionsProvider')]
    public function terminal_states_cannot_transition(OrderStatus $from, OrderStatus $to): void
    {
        $this->assertFalse(
            $from->canTransitionTo($to),
            "{$from->value} should NOT transition to {$to->value}"
        );
    }

    public static function invalidTransitionsProvider(): array
    {
        return [
            'confirmed → pending' => [OrderStatus::Confirmed, OrderStatus::Pending],
            'confirmed → rejected' => [OrderStatus::Confirmed, OrderStatus::Rejected],
            'confirmed → confirmed' => [OrderStatus::Confirmed, OrderStatus::Confirmed],
            'rejected → pending' => [OrderStatus::Rejected, OrderStatus::Pending],
            'rejected → confirmed' => [OrderStatus::Rejected, OrderStatus::Confirmed],
            'rejected → rejected' => [OrderStatus::Rejected, OrderStatus::Rejected],
            'pending → pending' => [OrderStatus::Pending, OrderStatus::Pending],
        ];
    }

    #[Test]
    public function pending_is_not_terminal(): void
    {
        $this->assertFalse(OrderStatus::Pending->isTerminal());
    }

    #[Test]
    public function confirmed_is_terminal(): void
    {
        $this->assertTrue(OrderStatus::Confirmed->isTerminal());
    }

    #[Test]
    public function rejected_is_terminal(): void
    {
        $this->assertTrue(OrderStatus::Rejected->isTerminal());
    }

    #[Test]
    public function allowed_transitions_from_pending_returns_both_terminal_states(): void
    {
        $allowed = OrderStatus::Pending->allowedTransitions();

        $this->assertCount(2, $allowed);
        $this->assertContains(OrderStatus::Confirmed, $allowed);
        $this->assertContains(OrderStatus::Rejected, $allowed);
    }
}
