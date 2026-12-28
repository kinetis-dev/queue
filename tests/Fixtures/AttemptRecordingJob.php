<?php

declare(strict_types=1);

namespace Kinetis\Queue\Tests\Fixtures;

use Kinetis\Queue\Job;
use Kinetis\Queue\JobAttempt;
use RuntimeException;

/**
 * Records the JobAttempt it was handed, then fails, so a worker test can
 * watch the attempt number advance across releases.
 */
final readonly class AttemptRecordingJob implements Job
{
    public function __construct(
        public bool $fail = true,
    ) {}

    public function handle(JobAttempt $attempt, Recorder $recorder): void
    {
        $recorder->record($attempt->number . ($attempt->last ? " last" : ""));

        if ($this->fail) {
            throw new RuntimeException("attempt {$attempt->number} failed");
        }
    }
}
