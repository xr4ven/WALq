<?php

declare(strict_types=1);

namespace SqliteAntilockQueue\Exceptions;

use RuntimeException;
use Throwable;

final class LockExhaustedException extends RuntimeException
{
    public function __construct(
        string $message,
        private readonly int $attempts = 0,
        ?Throwable $previous = null
    ) {
        parent::__construct($message, 0, $previous);
    }

    public function attempts(): int
    {
        return $this->attempts;
    }
}
