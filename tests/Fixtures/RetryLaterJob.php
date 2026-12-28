<?php

declare(strict_types=1);

namespace Kinetis\Queue\Tests\Fixtures;

use Kinetis\Queue\Exception\RetryLater;
use Kinetis\Queue\Job;

final readonly class RetryLaterJob implements Job
{
    public function __construct(
        public int $seconds,
    ) {}

    public function handle(): void
    {
        throw new RetryLater($this->seconds, "Receiver asked for {$this->seconds}s.");
    }
}
