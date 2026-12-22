<?php

declare(strict_types=1);

namespace SqliteAntilockQueue;

use PDO;
use PDOException;
use RuntimeException;
use SqliteAntilockQueue\Exceptions\LockExhaustedException;
use Throwable;
use WeakMap;

final class Connection
{
    private const MAX_ATTEMPTS = 8;
    private const BASE_DELAY_MICROSECONDS = 5000;
    private const MAX_DELAY_MICROSECONDS = 250000;
    private const LOCK_TIMEOUT_NANOSECONDS = 5_000_000_000;
    private const LOCK_POLL_MICROSECONDS = 100;
    private const BUSY_DRIVER_CODES = [5, 6];
    private const PRAGMAS = [
        'PRAGMA journal_mode = WAL',
        'PRAGMA synchronous = NORMAL',
        'PRAGMA busy_timeout = 5000',
        'PRAGMA foreign_keys = ON',
        'PRAGMA temp_store = MEMORY',
    ];

    private static ?WeakMap $locks = null;

    private function __construct()
    {
    }

    public static function connect(string $path): PDO
    {
        self::ensureDirectory($path);

        $lock = self::openLock($path);
        $locked = self::acquireLock($lock);

        try {
            $pdo = new PDO('sqlite:' . $path, null, null, [
                PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
                PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC,
                PDO::ATTR_TIMEOUT => 5,
            ]);

            foreach (self::PRAGMAS as $pragma) {
                $pdo->exec($pragma);
            }
        } finally {
            if ($locked) {
                self::toggleLock($lock, LOCK_UN);
            }
        }

        if ($lock !== null) {
            self::$locks ??= new WeakMap();
            self::$locks[$pdo] = $lock;
        }

        return $pdo;
    }

    public static function immediate(PDO $pdo, callable $work): mixed
    {
        $lock = self::lockFor($pdo);
        $locked = self::acquireLock($lock);

        try {
            return self::runWithRetries($pdo, $work);
        } finally {
            if ($locked) {
                self::toggleLock($lock, LOCK_UN);
            }
        }
    }

    private static function runWithRetries(PDO $pdo, callable $work): mixed
    {
        $attempt = 0;

        while (true) {
            $attempt++;

            try {
                $pdo->exec('BEGIN IMMEDIATE');

                try {
                    $result = $work($pdo);
                    $pdo->exec('COMMIT');

                    return $result;
                } catch (Throwable $failure) {
                    self::rollbackQuietly($pdo);

                    throw $failure;
                }
            } catch (Throwable $failure) {
                if (!self::isBusy($failure)) {
                    throw $failure;
                }

                if ($attempt >= self::MAX_ATTEMPTS) {
                    throw new LockExhaustedException(
                        sprintf('SQLite write lock was not acquired after %d attempts.', self::MAX_ATTEMPTS),
                        $attempt,
                        $failure
                    );
                }

                self::pause($attempt);
            }
        }
    }

    private static function openLock(string $path): mixed
    {
        if ($path === ':memory:' || str_starts_with($path, 'file:')) {
            return null;
        }

        $handle = @fopen($path . '.lock', 'c');

        return $handle === false ? null : $handle;
    }

    private static function acquireLock(mixed $handle): bool
    {
        if ($handle === null) {
            return false;
        }

        $deadline = hrtime(true) + self::LOCK_TIMEOUT_NANOSECONDS;

        while (!@flock($handle, LOCK_EX | LOCK_NB)) {
            if (hrtime(true) >= $deadline) {
                return false;
            }

            usleep(self::LOCK_POLL_MICROSECONDS);
        }

        return true;
    }

    private static function lockFor(PDO $pdo): mixed
    {
        if (self::$locks === null || !isset(self::$locks[$pdo])) {
            return null;
        }

        return self::$locks[$pdo];
    }

    private static function toggleLock(mixed $handle, int $operation): void
    {
        if ($handle !== null) {
            @flock($handle, $operation);
        }
    }

    private static function ensureDirectory(string $path): void
    {
        if ($path === ':memory:' || str_starts_with($path, 'file:')) {
            return;
        }

        $directory = dirname($path);

        if ($directory === '' || $directory === '.' || is_dir($directory)) {
            return;
        }

        if (!mkdir($directory, 0775, true) && !is_dir($directory)) {
            throw new RuntimeException(sprintf('Unable to create the database directory "%s".', $directory));
        }

        @chmod($directory, 0775);
    }

    private static function isBusy(Throwable $failure): bool
    {
        for ($current = $failure; $current !== null; $current = $current->getPrevious()) {
            if ($current instanceof PDOException) {
                $driverCode = (int) ($current->errorInfo[1] ?? 0);

                if (in_array($driverCode, self::BUSY_DRIVER_CODES, true)) {
                    return true;
                }
            }

            $message = strtolower($current->getMessage());

            if (
                str_contains($message, 'database is locked')
                || str_contains($message, 'database is busy')
                || str_contains($message, 'database table is locked')
                || str_contains($message, 'sqlite_busy')
                || str_contains($message, 'sqlite_locked')
            ) {
                return true;
            }
        }

        return false;
    }

    private static function rollbackQuietly(PDO $pdo): void
    {
        try {
            $pdo->exec('ROLLBACK');
        } catch (Throwable) {
        }
    }

    private static function pause(int $attempt): void
    {
        $ceiling = min(self::MAX_DELAY_MICROSECONDS, self::BASE_DELAY_MICROSECONDS * (2 ** ($attempt - 1)));
        usleep($ceiling + random_int(0, $ceiling));
    }
}
