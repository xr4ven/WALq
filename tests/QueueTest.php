<?php

declare(strict_types=1);

use SqliteAntilockQueue\Connection;
use SqliteAntilockQueue\Exceptions\LockExhaustedException;
use SqliteAntilockQueue\Queue;
use SqliteAntilockQueue\Schema;

$composerAutoload = dirname(__DIR__) . '/vendor/autoload.php';

if (is_file($composerAutoload)) {
    require_once $composerAutoload;
} else {
    require_once dirname(__DIR__) . '/src/Exceptions/LockExhaustedException.php';
    require_once dirname(__DIR__) . '/src/Connection.php';
    require_once dirname(__DIR__) . '/src/Schema.php';
    require_once dirname(__DIR__) . '/src/Queue.php';
}

function assertSame(mixed $expected, mixed $actual, string $context = ''): void
{
    if ($expected !== $actual) {
        throw new RuntimeException(sprintf(
            '%sExpected %s, got %s.',
            $context === '' ? '' : $context . ': ',
            var_export($expected, true),
            var_export($actual, true)
        ));
    }
}

function assertTrue(bool $condition, string $context = ''): void
{
    if (!$condition) {
        throw new RuntimeException($context === '' ? 'Expected true.' : $context . ': expected true.');
    }
}

function assertNull(mixed $actual, string $context = ''): void
{
    assertSame(null, $actual, $context);
}

function fetchRows(string $dbPath, string $query, array $parameters = []): array
{
    $pdo = new PDO('sqlite:' . $dbPath, null, null, [
        PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
        PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC,
    ]);
    $statement = $pdo->prepare($query);
    $statement->execute($parameters);

    return $statement->fetchAll();
}

function fetchRow(string $dbPath, string $query, array $parameters = []): ?array
{
    $rows = fetchRows($dbPath, $query, $parameters);

    return $rows[0] ?? null;
}

function removeDirectory(string $path): void
{
    if (is_file($path) || is_link($path)) {
        @unlink($path);

        return;
    }

    if (!is_dir($path)) {
        return;
    }

    $entries = scandir($path);

    if ($entries !== false) {
        foreach ($entries as $entry) {
            if ($entry === '.' || $entry === '..') {
                continue;
            }

            removeDirectory($path . DIRECTORY_SEPARATOR . $entry);
        }
    }

    @rmdir($path);
}

$passed = 0;
$failed = 0;
$tempRoots = [];

$test = static function (string $name, callable $body) use (&$passed, &$failed): void {
    try {
        $body();
        $passed++;
        echo 'PASS  ' . $name . PHP_EOL;
    } catch (Throwable $failure) {
        $failed++;
        echo 'FAIL  ' . $name . PHP_EOL;
        echo '      ' . $failure->getMessage() . PHP_EOL;
    }
};

$makeDatabasePath = static function (string $label) use (&$tempRoots): string {
    $root = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'walq-test-' . $label . '-' . bin2hex(random_bytes(4));
    $tempRoots[] = $root;

    return $root . DIRECTORY_SEPARATOR . 'storage' . DIRECTORY_SEPARATOR . 'queue.sqlite';
};

$test('open creates missing directories, database file and pragmas', static function () use ($makeDatabasePath): void {
    $dbPath = $makeDatabasePath('create');
    assertTrue(!is_dir(dirname($dbPath)), 'directory must not exist before open');
    $queue = Queue::open($dbPath);
    assertTrue(is_dir(dirname($dbPath)), 'parent directory must exist');
    assertTrue(is_file($dbPath), 'database file must exist');

    if (DIRECTORY_SEPARATOR === '/') {
        assertSame(0775, fileperms(dirname($dbPath)) & 0777, 'directory mode');
    }

    unset($queue);
    $pdo = Connection::connect($dbPath);
    assertSame('wal', $pdo->query('PRAGMA journal_mode')->fetchColumn());
    assertSame(1, (int) $pdo->query('PRAGMA synchronous')->fetchColumn());
    assertSame(5000, (int) $pdo->query('PRAGMA busy_timeout')->fetchColumn());
    assertSame(1, (int) $pdo->query('PRAGMA foreign_keys')->fetchColumn());
    assertSame(2, (int) $pdo->query('PRAGMA temp_store')->fetchColumn());
    Schema::migrate($pdo);
    Schema::migrate($pdo);
    unset($pdo);
    $tableNames = array_column(fetchRows($dbPath, "SELECT name FROM sqlite_master WHERE type = 'table'"), 'name');
    assertTrue(in_array('jobs', $tableNames, true), 'jobs table must exist');
    assertTrue(in_array('failed_jobs', $tableNames, true), 'failed_jobs table must exist');
    assertSame(1, (int) fetchRow($dbPath, "SELECT COUNT(*) AS total FROM sqlite_master WHERE type = 'table' AND name = 'jobs'")['total']);
});

$test('dedupeKey keeps a single job and returns null for duplicates', static function () use ($makeDatabasePath): void {
    $dbPath = $makeDatabasePath('dedupe');
    $queue = Queue::open($dbPath);
    $firstId = $queue->push('mail.send', ['to' => 'dev@example.com'], 0, 0, 'mail:1');
    assertTrue(is_int($firstId), 'first push must return an id');
    assertNull($queue->push('mail.send', ['to' => 'dev@example.com'], 0, 0, 'mail:1'), 'duplicate push');
    assertNull($queue->push('mail.send', ['to' => 'other@example.com'], 9, 0, 'mail:1'), 'duplicate push with other options');
    $secondId = $queue->push('mail.send', ['to' => 'ops@example.com'], 0, 0, 'mail:2');
    assertTrue(is_int($secondId) && $secondId !== $firstId, 'different dedupe key must insert');
    $thirdId = $queue->push('audit.log', ['n' => 1]);
    $fourthId = $queue->push('audit.log', ['n' => 1]);
    assertTrue(is_int($thirdId) && is_int($fourthId) && $fourthId !== $thirdId, 'missing dedupe key must not deduplicate');
    $total = (int) fetchRow($dbPath, 'SELECT COUNT(*) AS total FROM jobs')['total'];
    assertSame(4, $total);
    $stored = fetchRow($dbPath, 'SELECT payload FROM jobs WHERE id = :id', ['id' => $firstId]);
    assertSame(json_encode(['to' => 'dev@example.com']), $stored['payload']);
});

$test('dedupeKey becomes available again after ack', static function () use ($makeDatabasePath): void {
    $dbPath = $makeDatabasePath('dedupe-release');
    $queue = Queue::open($dbPath);
    $jobId = $queue->push('unique.task', ['n' => 1], 0, 0, 'unique:1');
    assertTrue(is_int($jobId), 'first push must return an id');
    $job = $queue->claim('worker-a', 30);
    assertTrue($job !== null, 'job must be claimable');
    assertTrue($queue->ack($jobId, 'worker-a', (int) $job['fencing_token']), 'ack must succeed');
    $nextId = $queue->push('unique.task', ['n' => 2], 0, 0, 'unique:1');
    assertTrue(is_int($nextId) && $nextId !== $jobId, 'dedupe key must be reusable after ack');
});

$test('claim respects priority, availability and id order', static function () use ($makeDatabasePath): void {
    $dbPath = $makeDatabasePath('order');
    $queue = Queue::open($dbPath);
    $before = time();
    $lowId = $queue->push('task', ['n' => 'low'], 1);
    $highFirstId = $queue->push('task', ['n' => 'high-1'], 5);
    $highSecondId = $queue->push('task', ['n' => 'high-2'], 5);
    $delayedId = $queue->push('task', ['n' => 'delayed'], 100, 60);
    $claimStartedAt = time();
    $first = $queue->claim('worker-a', 30);
    $second = $queue->claim('worker-a', 30);
    $third = $queue->claim('worker-a', 30);
    $fourth = $queue->claim('worker-a', 30);
    assertTrue($first !== null && $second !== null && $third !== null, 'three jobs must be claimable');
    assertSame($highFirstId, (int) $first['id']);
    assertSame($highSecondId, (int) $second['id']);
    assertSame($lowId, (int) $third['id']);
    assertNull($fourth, 'delayed job must not be claimed early');
    assertSame('running', $first['status']);
    assertSame('worker-a', $first['worker_id']);
    assertSame(1, (int) $first['attempts']);
    assertSame(1, (int) $first['fencing_token']);
    assertSame(json_encode(['n' => 'high-1']), $first['payload']);
    assertTrue((int) $first['lease_until'] >= $claimStartedAt + 30, 'lease_until must cover the lease window');
    $delayed = fetchRow($dbPath, 'SELECT * FROM jobs WHERE id = :id', ['id' => $delayedId]);
    assertSame('pending', $delayed['status']);
    assertTrue((int) $delayed['available_at'] >= $before + 60, 'delayed job must stay in the future');
});

$test('expired lease is recovered by another worker', static function () use ($makeDatabasePath): void {
    $dbPath = $makeDatabasePath('lease');
    $queue = Queue::open($dbPath);
    $jobId = $queue->push('report.build', ['report' => 7], 0, 0, 'report:7');
    assertTrue(is_int($jobId), 'push must return an id');
    $first = $queue->claim('worker-a', 1);
    assertTrue($first !== null, 'first claim must return the job');
    assertSame(1, (int) $first['attempts']);
    assertSame(1, (int) $first['fencing_token']);
    assertNull($queue->claim('worker-b', 30), 'active lease must not be stolen');
    sleep(1);
    $recoveryStartedAt = time();
    $recovered = $queue->claim('worker-b', 30);
    assertTrue($recovered !== null, 'expired lease must be claimable');
    assertSame($jobId, (int) $recovered['id']);
    assertSame('worker-b', $recovered['worker_id']);
    assertSame('running', $recovered['status']);
    assertSame(2, (int) $recovered['attempts']);
    assertSame(2, (int) $recovered['fencing_token']);
    assertTrue((int) $recovered['lease_until'] >= $recoveryStartedAt + 30, 'lease must be renewed');
    unset($queue);
});

$test('stale fencing token is rejected by ack and fail', static function () use ($makeDatabasePath): void {
    $dbPath = $makeDatabasePath('fencing');
    $queue = Queue::open($dbPath);
    $jobId = $queue->push('thumbnail.render', ['asset' => 99]);
    assertTrue(is_int($jobId), 'push must return an id');
    $first = $queue->claim('worker-a', 0);
    assertTrue($first !== null, 'first claim must return the job');
    assertSame(1, (int) $first['fencing_token']);
    $second = $queue->claim('worker-b', 30);
    assertTrue($second !== null, 'expired lease must be reclaimed');
    assertSame(2, (int) $second['fencing_token']);
    assertSame(false, $queue->ack($jobId, 'worker-a', 1), 'stale ack must be rejected');
    assertSame(false, $queue->ack($jobId, 'worker-b', 1), 'wrong token ack must be rejected');
    assertSame(false, $queue->fail($jobId, 'worker-a', 1, 'late failure'), 'stale fail must be rejected');
    assertSame(false, $queue->fail($jobId, 'worker-b', 1, 'late failure'), 'wrong token fail must be rejected');
    $row = fetchRow($dbPath, 'SELECT * FROM jobs WHERE id = :id', ['id' => $jobId]);
    assertTrue($row !== null, 'job must still exist');
    assertSame('worker-b', $row['worker_id']);
    assertSame('running', $row['status']);
    assertSame(2, (int) $row['attempts']);
    assertSame(2, (int) $row['fencing_token']);
    assertSame(0, (int) fetchRow($dbPath, 'SELECT COUNT(*) AS total FROM failed_jobs')['total']);
    assertTrue($queue->ack($jobId, 'worker-b', 2), 'current owner must ack');
    assertNull(fetchRow($dbPath, 'SELECT * FROM jobs WHERE id = :id', ['id' => $jobId]));
    assertSame(false, $queue->ack($jobId, 'worker-b', 2), 'second ack must be rejected');
});

$test('fail requeues until maxAttempts and then archives to failed_jobs', static function () use ($makeDatabasePath): void {
    $dbPath = $makeDatabasePath('fail');
    $queue = Queue::open($dbPath);
    $jobId = $queue->push('invoice.export', ['invoice' => 42], 7, 0, 'invoice:42');
    assertTrue(is_int($jobId), 'push must return an id');
    $first = $queue->claim('worker-a', 30);
    assertTrue($first !== null, 'first claim must return the job');
    assertSame(1, (int) $first['attempts']);
    assertSame(1, (int) $first['fencing_token']);
    assertTrue($queue->fail($jobId, 'worker-a', 1, 'temporary outage', 2, 0), 'first failure must requeue');
    $retried = fetchRow($dbPath, 'SELECT * FROM jobs WHERE id = :id', ['id' => $jobId]);
    assertTrue($retried !== null, 'job must stay queued');
    assertSame('pending', $retried['status']);
    assertSame(1, (int) $retried['attempts']);
    assertNull($retried['worker_id']);
    assertNull($retried['lease_until']);
    assertTrue((int) $retried['available_at'] <= time(), 'retry must be available immediately');
    assertSame(1, (int) $retried['fencing_token']);
    $second = $queue->claim('worker-b', 30);
    assertTrue($second !== null, 'requeued job must be claimable');
    assertSame($jobId, (int) $second['id']);
    assertSame(2, (int) $second['attempts']);
    assertSame(2, (int) $second['fencing_token']);
    assertTrue($queue->fail($jobId, 'worker-b', 2, 'permanent failure', 2, 0), 'final failure must archive');
    assertNull(fetchRow($dbPath, 'SELECT * FROM jobs WHERE id = :id', ['id' => $jobId]), 'job row must be removed');
    $archived = fetchRow($dbPath, 'SELECT * FROM failed_jobs WHERE job_id = :job_id', ['job_id' => $jobId]);
    assertTrue($archived !== null, 'failed job must be archived');
    assertSame('invoice.export', $archived['job_type']);
    assertSame(json_encode(['invoice' => 42]), $archived['payload']);
    assertSame(7, (int) $archived['priority']);
    assertSame(2, (int) $archived['attempts']);
    assertSame('worker-b', $archived['worker_id']);
    assertSame(2, (int) $archived['fencing_token']);
    assertSame('invoice:42', $archived['dedupe_key']);
    assertSame('permanent failure', $archived['error']);
    assertTrue((int) $archived['failed_at'] > 0, 'failed_at must be set');
    assertSame(1, (int) fetchRow($dbPath, 'SELECT COUNT(*) AS total FROM failed_jobs')['total']);
    assertNull($queue->claim('worker-c', 30), 'queue must be empty');
});

$test('fail honors retryDelaySeconds before requeued job becomes claimable', static function () use ($makeDatabasePath): void {
    $dbPath = $makeDatabasePath('retry-delay');
    $queue = Queue::open($dbPath);
    $jobId = $queue->push('webhook.deliver', ['endpoint' => 'billing']);
    assertTrue(is_int($jobId), 'push must return an id');
    $claimed = $queue->claim('worker-a', 30);
    assertTrue($claimed !== null, 'first claim must return the job');
    $before = time();
    assertTrue($queue->fail($jobId, 'worker-a', (int) $claimed['fencing_token'], 'timeout', 3, 30), 'failure must requeue');
    assertNull($queue->claim('worker-b', 30), 'delayed retry must not be claimable yet');
    $row = fetchRow($dbPath, 'SELECT * FROM jobs WHERE id = :id', ['id' => $jobId]);
    assertSame('pending', $row['status']);
    assertTrue((int) $row['available_at'] >= $before + 30, 'available_at must move into the future');
    assertNull($row['worker_id']);
    assertNull($row['lease_until']);
    assertSame(1, (int) $row['attempts']);
});

$test('Connection::immediate retries busy errors and throws LockExhaustedException', static function () use ($makeDatabasePath): void {
    $dbPath = $makeDatabasePath('exhaustion');
    $queue = Queue::open($dbPath);
    $jobId = $queue->push('locked.task', ['n' => 1]);
    assertTrue(is_int($jobId), 'push must return an id');
    unset($queue);
    $contender = new PDO('sqlite:' . $dbPath, null, null, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
    $contender->exec('BEGIN IMMEDIATE');
    $pdo = Connection::connect($dbPath);
    $pdo->exec('PRAGMA busy_timeout = 0');
    $startedAt = hrtime(true);
    $caught = null;

    try {
        Connection::immediate($pdo, static function (PDO $pdo) use ($jobId): bool {
            $statement = $pdo->prepare('DELETE FROM jobs WHERE id = :id');
            $statement->execute(['id' => $jobId]);

            return true;
        });
    } catch (LockExhaustedException $failure) {
        $caught = $failure;
    }

    $elapsedMilliseconds = (hrtime(true) - $startedAt) / 1e6;
    $contender->exec('ROLLBACK');
    unset($pdo, $contender);
    assertTrue($caught !== null, 'busy lock must exhaust retries');
    assertSame(8, $caught->attempts());
    assertTrue($caught->getPrevious() instanceof PDOException, 'previous busy error must be preserved');
    assertTrue($elapsedMilliseconds >= 30, 'backoff must pause between attempts');
    $row = fetchRow($dbPath, 'SELECT * FROM jobs WHERE id = :id', ['id' => $jobId]);
    assertTrue($row !== null, 'failed transaction must not change data');
});

$test('Connection::immediate rolls back and rethrows callback errors', static function () use ($makeDatabasePath): void {
    $dbPath = $makeDatabasePath('rollback');
    $queue = Queue::open($dbPath);
    $jobId = $queue->push('rollback.task', ['n' => 1]);
    assertTrue(is_int($jobId), 'push must return an id');
    unset($queue);
    $pdo = Connection::connect($dbPath);
    $caught = null;

    try {
        Connection::immediate($pdo, static function (PDO $pdo) use ($jobId): void {
            $statement = $pdo->prepare('DELETE FROM jobs WHERE id = :id');
            $statement->execute(['id' => $jobId]);

            throw new RuntimeException('callback failure');
        });
    } catch (RuntimeException $failure) {
        $caught = $failure;
    }

    unset($pdo);
    assertTrue($caught !== null && $caught->getMessage() === 'callback failure', 'original error must propagate');
    $row = fetchRow($dbPath, 'SELECT * FROM jobs WHERE id = :id', ['id' => $jobId]);
    assertTrue($row !== null, 'callback changes must be rolled back');
    assertSame('pending', $row['status']);
});

unset($queue);
gc_collect_cycles();

foreach ($tempRoots as $root) {
    removeDirectory($root);
}

echo PHP_EOL;
echo sprintf('Passed: %d, Failed: %d%s', $passed, $failed, PHP_EOL);

exit($failed === 0 ? 0 : 1);
