<?php

declare(strict_types=1);

namespace Kinetis\Queue;

/**
 * The delivery a job's handle() is running as, for a handler whose retry
 * policy depends on it: type-hint it as a handle() parameter. QueueWorker
 * binds one into each job's request scope; SyncQueue binds attempt 1 as
 * the last, since it never retries.
 *
 * $number is QueuedJob::$attempts, 1-indexed. $last is true when a throw
 * from this attempt is final: the attempt count has reached the effective
 * cap (the job's own maxAttempts, else the worker's default), so the job
 * is failed rather than released.
 */
final readonly class JobAttempt
{
    public function __construct(
        public int $number,
        public bool $last,
    ) {
        QueueContract::assertValidAttempts($number);
    }
}
