# WALq By. Doruk D. Inan

`walq` is a durable job queue built on SQLite. It uses WAL mode, `BEGIN IMMEDIATE`, exponential backoff with jitter and fencing tokens so writers survive high contention without `SQLITE_BUSY` failures. It needs no Redis or RabbitMQ; PHP and SQLite are enough.

## Requirements

- PHP 8.2 or newer
- `ext-pdo` and `ext-pdo_sqlite`
- SQLite 3.35 or newer (for `UPDATE ... RETURNING`)

## Download and install

The URLs below are placeholders. Replace `<user>` with the GitHub account that hosts the repository. The ZIP links assume the repository is named `walq` and its default branch is `main`; the archive extracts to the `walq-main` folder.

### Git

Run in cmd or PowerShell:

```bat
git clone https://github.com/<user>/walq
cd walq
```

### Without Git: cmd

Download the ZIP with `curl.exe` and extract it with `tar.exe` (included in Windows 10 1803 and newer):

```bat
curl.exe -L -o walq.zip https://github.com/<user>/walq/archive/refs/heads/main.zip
tar -xf walq.zip
cd walq-main
```

If `tar` is not available, let PowerShell extract the archive from cmd:

```bat
powershell -NoProfile -Command "Expand-Archive -Path .\walq.zip -DestinationPath ."
cd walq-main
```

### Without Git: PowerShell

Download with `Invoke-WebRequest` and extract with `Expand-Archive`:

```powershell
Invoke-WebRequest -Uri "https://github.com/<user>/walq/archive/refs/heads/main.zip" -OutFile "walq.zip"
Expand-Archive -Path ".\walq.zip" -DestinationPath "."
cd .\walq-main
```

Or download with `curl.exe` from PowerShell:

```powershell
curl.exe -L -o walq.zip https://github.com/<user>/walq/archive/refs/heads/main.zip
Expand-Archive -Path ".\walq.zip" -DestinationPath "."
cd .\walq-main
```

### Composer

`composer.json` maps the `SqliteAntilockQueue\` namespace to `src/` with PSR-4:

```bat
composer install
```

To use `walq` from another project before it is published on Packagist, add a path repository to that project's `composer.json`:

```json
{
    "repositories": [{"type": "path", "url": "../walq"}],
    "require": {"xr4ven/walq": "*@dev"}
}
```

Composer is optional. Without it, `tests/QueueTest.php` and `benchmarks/stress.php` load the classes directly with `require_once`, so no `vendor/` directory is needed.

## Usage

```php
<?php

use SqliteAntilockQueue\Queue;

$queue = Queue::open(__DIR__ . '/storage/queue.sqlite');

$jobId = $queue->push('mail.send', ['to' => 'dev@example.com'], priority: 5, dedupeKey: 'mail:42');

$job = $queue->claim('worker-1', leaseSeconds: 30);

if ($job !== null) {
    $payload = json_decode($job['payload'], true);
    $queue->ack((int) $job['id'], 'worker-1', (int) $job['fencing_token']);
    $queue->fail((int) $job['id'], 'worker-1', (int) $job['fencing_token'], 'smtp timeout', maxAttempts: 3, retryDelaySeconds: 10);
}
```

`Queue::open()` creates the database file and parent folders when needed, applies the PRAGMAs and prepares the schema.

## API

- `Queue::open(string $dbPath): self` opens the queue and runs the schema migration.
- `push(string $jobType, array $payload, int $priority = 0, int $delaySeconds = 0, ?string $dedupeKey = null): ?int` adds a job. It returns `null` when `dedupeKey` already exists.
- `claim(string $workerId, int $leaseSeconds = 30): ?array` leases the next ready job. It returns `null` when no job is available.
- `ack(int $jobId, string $workerId, int $fencingToken): bool` completes the job. It returns `false` unless all three values match.
- `fail(int $jobId, string $workerId, int $fencingToken, string $error, int $maxAttempts = 3, int $retryDelaySeconds = 10): bool` retries the job or moves it to `failed_jobs`.

## Behavior notes

- Every connection applies these PRAGMAs in order: `journal_mode = WAL`, `synchronous = NORMAL`, `busy_timeout = 5000`, `foreign_keys = ON`, `temp_store = MEMORY`.
- All writes are short `BEGIN IMMEDIATE` transactions. Readers do not block writers; writers line up.
- Processes that open the same database through this library serialize writes with `flock` on a `<database-file>.lock` file next to the database. This avoids the slow SQLite busy-wait loop. The gate wait is limited to 5 seconds; on timeout the operation skips the gate and continues on SQLite's own `BEGIN IMMEDIATE`, `busy_timeout` and retry path. That path also covers writers that do not use this library.
- On `SQLITE_BUSY` or `database is locked`, the open transaction is rolled back and the operation is retried up to 8 times with exponential backoff and random jitter. After 8 failed attempts it throws `LockExhaustedException`.
- `claim()` is a single atomic `UPDATE ... RETURNING *`. It picks pending jobs whose `available_at` is due, or running jobs whose lease has expired, in `priority DESC, available_at ASC, id ASC` order.
- Each `claim()` increments `attempts` and `fencing_token` and sets `lease_until` to now + `leaseSeconds`.
- `ack()` and `fail()` only act when `id`, `worker_id` and `fencing_token` all match. A worker that reclaims an expired lease bumps the token; a late old worker gets `false` and cannot touch the row.
- In `fail()`, when `attempts < maxAttempts` the job goes back to `pending`, `available_at` is pushed forward and `worker_id` and `lease_until` are cleared. Otherwise the job moves to `failed_jobs` (original job data, error message and `failed_at`) in the same transaction and is deleted from `jobs`.
- `dedupe_key` is enforced by a database-level `UNIQUE` constraint and allows multiple `NULL` values. A second `push()` with the same key uses `INSERT ... ON CONFLICT DO NOTHING` and returns `null`; even in a race only one row is inserted. The key is free again after the job leaves `jobs` through `ack()` or a move to `failed_jobs`.
- The `payload` in a `claim()` row is a JSON string; decode it with `json_decode($job['payload'], true)`. All time fields are Unix seconds.
- `Schema::migrate(PDO $pdo)` is idempotent. It creates the `jobs` and `failed_jobs` tables and the composite index on `(status, available_at, priority, id)`.

## Tests and benchmark

```bat
php tests/QueueTest.php
php benchmarks/stress.php
```

- `tests/QueueTest.php` needs no dependencies. It prints the passed and failed counts and exits non-zero on failure.
- `benchmarks/stress.php` processes 5,000 jobs with 16 parallel PHP CLI worker processes. It creates its own temporary database and deletes it at the end. It prints total time, jobs per second, lost jobs and the uncaught `SQLITE_BUSY` count as a table.
