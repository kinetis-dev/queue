<?php

declare(strict_types=1);

namespace Kinetis\Queue\Tests\Fixtures;

use DateTimeImmutable;
use Kinetis\Queue\Attributes\Sensitive;

/**
 * A method, not a constructor, whose parameters JobSerializer's argument
 * rule is applied to.
 */
final class MethodArguments
{
    public function run(string $id, Priority $priority, DateTimeImmutable $at, #[Sensitive] array $secret = []): void {}
}
