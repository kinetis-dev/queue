<?php

declare(strict_types=1);

namespace Kinetis\Queue\Exception;

use RuntimeException;
use Throwable;

/**
 * Thrown from a job's handle() to choose its own retry delay: the worker
 * releases the job for exactly $seconds instead of the backoff it would
 * have computed. Everything else is an ordinary failure: the attempt
 * counts, and at the attempt cap the job is failed as any other throw
 * is, with the delay unused.
 *
 * MAX_SECONDS is ten hours. SQS refuses a visibility timeout longer than
 * what is left of a received message's twelve hours, and a refused
 * release() stops the worker, so a longer delay would leave the handler's
 * own run time no room under that limit.
 */
final class RetryLater extends RuntimeException
{
    public const int MAX_SECONDS = 36000;

    /**
     * $message is what the worker's failure log line reports; it defaults
     * to naming the delay.
     *
     * @throws InvalidQueueArgumentException when $seconds is outside 0..MAX_SECONDS
     */
    public function __construct(
        public readonly int $seconds,
        string $message = '',
        ?Throwable $previous = null,
    ) {
        if ($seconds < 0 || $seconds > self::MAX_SECONDS) {
            throw InvalidQueueArgumentException::retryLaterOutOfRange($seconds, self::MAX_SECONDS);
        }

        parent::__construct($message !== '' ? $message : "Retry requested in {$seconds}s.", 0, $previous);
    }
}
