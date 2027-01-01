<?php

declare(strict_types=1);

namespace Kinetis\Queue;

use Kinetis\Container\RequestScope;
use Kinetis\Queue\Attributes\Sensitive;

/**
 * The job QueuedListenerInvoker pushes for a ShouldQueue listener:
 * plain data only (class-strings, the event's serialized constructor
 * arguments), reconstructing both the listener and the event on the
 * worker side.
 *
 * handle() is typed against the concrete RequestScope class, not
 * Psr\Container\ContainerInterface: `RequestScope::class` is the id a
 * RequestScope answers with itself, the same self-injection
 * BearerAuthMiddleware and JwtAuthMiddleware rely on.
 *
 * $eventArgs already holds an earlier JobSerializer::serialize() call's
 * output, so serializing this job walks values that are already wire
 * values and passes them through unchanged. The event's own constructor
 * parameter types are what restore it on the worker side.
 *
 * $eventArgs is #[Sensitive] because redaction reflects this class, not
 * the event's: a final failure logs which listener and event failed, never
 * what the event carried.
 */
final readonly class InvokeListenerJob implements Job
{
    /**
     * @param class-string $listenerClass
     * @param class-string $eventClass
     * @param array<string, mixed> $eventArgs
     */
    public function __construct(
        private string $listenerClass,
        private string $method,
        private string $eventClass,
        #[Sensitive]
        private array $eventArgs,
    ) {}

    public function handle(RequestScope $scope): void
    {
        /** @var object $listener */
        $listener = $scope->get($this->listenerClass);
        $event = JobSerializer::deserialize($this->eventClass, $this->eventArgs);

        // The listener registry found the method on its class at discovery.
        $listener->{$this->method}($event); // @phpstan-ignore method.dynamicName
    }
}
