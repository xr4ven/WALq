<?php

declare(strict_types=1);

use SqliteAntilockQueue\Exceptions\LockExhaustedException;
use SqliteAntilockQueue\Queue;

$composerAutoload = dirname(__DIR__) . '/vendor/autoload.php';

if (is_file($composerAutoload)) {
    require_once $composerAutoload;
} else {
    require_once dirname(__DIR__) . '/src/Exceptions/LockExhaustedException.php';
    require_once dirname(__DIR__) . '/src/Connection.php';
    require_once dirname(__DIR__) . '/src/Schema.php';
    require_once dirname(__DIR__) . '/src/Queue.php';
}

const WORKER_COUNT = 16;
const JOB_COUNT = 5000;
const LEASE_SECONDS = 30;
const IDLE_CLAIMS_BEFORE_EXIT = 5;
const IDLE_PAUSE_MICROSECONDS = 20000;

function isBusyFailure(Throwable $failure): bool
{
    if ($failure instanceof LockExhaustedException) {
        return true;
    }

    for ($current = $failure; $current !== null; $current = $current->getPrevious()) {
        if (!$current instanceof PDOException) {
            continue;
        }

        $driverCode = (int) ($current->errorInfo[1] ?? 0);

        if ($driverCode === 5 || $driverCode === 6) {
            return true;
        }

        $message = strtolower($current->getMessage());

        if (
            str_contains($message, 'database is locked')
            || str_contains($message, 'database is busy')
            || str_contains($message, 'sqlite_busy')
        ) {
            return true;
        }
    }

    return false;
}

function performSimulatedWork(): void
{
    $startedAt = hrtime(true);
    $duration = random_int(100000, 400000);

    while (hrtime(true) - $startedAt < $duration) {
    }
}

function runWorker(string $dbPath, string $workerId): array
{
    $queue = Queue::open($dbPath);
    $processed = 0;
    $busyErrors = 0;
    $errors = 0;
    $ackFailures = 0;
    $idleClaims = 0;

    while (true) {
        try {
            $job = $queue->claim($workerId, LEASE_SECONDS);
        } catch (Throwable $failure) {
            $busyErrors += isBusyFailure($failure) ? 1 : 0;
            $errors++;
            fwrite(STDERR, sprintf('[%s] claim failed: %s%s', $workerId, $failure->getMessage(), PHP_EOL));
            break;
        }

        if ($job === null) {
            $idleClaims++;

            if ($idleClaims >= IDLE_CLAIMS_BEFORE_EXIT) {
                break;
            }

            usleep(IDLE_PAUSE_MICROSECONDS);
            continue;
        }

        $idleClaims = 0;
        performSimulatedWork();

        try {
            $acknowledged = $queue->ack((int) $job['id'], $workerId, (int) $job['fencing_token']);
        } catch (Throwable $failure) {
            $busyErrors += isBusyFailure($failure) ? 1 : 0;
            $errors++;
            fwrite(STDERR, sprintf('[%s] ack failed: %s%s', $workerId, $failure->getMessage(), PHP_EOL));
            break;
        }

        if ($acknowledged) {
            $processed++;
            continue;
        }

        $ackFailures++;
        $errors++;
        fwrite(STDERR, sprintf('[%s] ack rejected for job %d%s', $workerId, (int) $job['id'], PHP_EOL));
    }

    return [
        'worker' => $workerId,
        'processed' => $processed,
        'busy_errors' => $busyErrors,
        'errors' => $errors,
        'ack_failures' => $ackFailures,
    ];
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

function printRow(string $label, string $value): void
{
    printf("%-30s %s%s", $label, $value, PHP_EOL);
}

function executeBenchmark(string $tempRoot): int
{
    $dbPath = $tempRoot . DIRECTORY_SEPARATOR . 'queue.sqlite';
    $startedAt = hrtime(true);
    $seedStartedAt = hrtime(true);
    $queue = Queue::open($dbPath);
    $pushed = 0;

    for ($index = 0; $index < JOB_COUNT; $index++) {
        $jobId = $queue->push(
            'benchmark.job',
            ['index' => $index, 'body' => str_repeat('x', 96)],
            $index % 5
        );

        if ($jobId !== null) {
            $pushed++;
        }
    }

    unset($queue);
    $seedSeconds = (hrtime(true) - $seedStartedAt) / 1_000_000_000;
    $processingStartedAt = hrtime(true);
    $processes = [];

    for ($worker = 1; $worker <= WORKER_COUNT; $worker++) {
        $workerId = sprintf('worker-%02d', $worker);
        $pipes = [];
        $process = proc_open(
            [PHP_BINARY, __FILE__, '--worker', $dbPath, $workerId],
            [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
            $pipes
        );

        if (!is_resource($process)) {
            throw new RuntimeException(sprintf('Unable to start %s.', $workerId));
        }

        fclose($pipes[0]);
        $processes[$workerId] = ['process' => $process, 'stdout' => $pipes[1], 'stderr' => $pipes[2]];
    }

    $processed = 0;
    $busyErrors = 0;
    $workerErrors = 0;
    $ackFailures = 0;

    foreach ($processes as $workerId => $handles) {
        $stdout = (string) stream_get_contents($handles['stdout']);
        fclose($handles['stdout']);
        $stderr = (string) stream_get_contents($handles['stderr']);
        fclose($handles['stderr']);
        $exitCode = proc_close($handles['process']);
        $summary = null;
        $lines = preg_split('/\R/', trim($stdout)) ?: [];

        foreach (array_reverse($lines) as $line) {
            $decoded = json_decode($line, true);

            if (is_array($decoded) && ($decoded['worker'] ?? null) === $workerId) {
                $summary = $decoded;
                break;
            }
        }

        if ($summary === null) {
            $workerErrors++;
            fwrite(STDERR, sprintf('[%s] missing worker summary (exit %d): %s%s', $workerId, $exitCode, trim($stderr), PHP_EOL));
            continue;
        }

        $processed += (int) $summary['processed'];
        $busyErrors += (int) $summary['busy_errors'];
        $workerErrors += (int) $summary['errors'];
        $ackFailures += (int) $summary['ack_failures'];

        if ($exitCode !== 0) {
            $workerErrors++;
        }
    }

    $processingSeconds = (hrtime(true) - $processingStartedAt) / 1_000_000_000;
    $totalSeconds = (hrtime(true) - $startedAt) / 1_000_000_000;
    $inspection = new PDO('sqlite:' . $dbPath, null, null, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
    $remaining = (int) $inspection->query('SELECT COUNT(*) FROM jobs')->fetchColumn();
    $archived = (int) $inspection->query('SELECT COUNT(*) FROM failed_jobs')->fetchColumn();
    unset($inspection);
    $lost = $pushed - $processed - $remaining;
    $passed = $pushed === JOB_COUNT
        && $processed === JOB_COUNT
        && $remaining === 0
        && $lost === 0
        && $busyErrors === 0
        && $workerErrors === 0
        && $ackFailures === 0;
    $throughput = $processingSeconds > 0 ? $processed / $processingSeconds : 0.0;

    echo PHP_EOL;
    printRow('Metric', 'Value');
    printRow('------------------------------', '-----------');
    printRow('Workers', (string) WORKER_COUNT);
    printRow('Jobs pushed', (string) $pushed);
    printRow('Jobs processed (acked)', (string) $processed);
    printRow('Seed time (s)', number_format($seedSeconds, 3, '.', ''));
    printRow('Processing time (s)', number_format($processingSeconds, 3, '.', ''));
    printRow('Total time (s)', number_format($totalSeconds, 3, '.', ''));
    printRow('Throughput (jobs/sec)', number_format($throughput, 1, '.', ''));
    printRow('Lost jobs', (string) $lost);
    printRow('Uncaught SQLITE_BUSY', (string) $busyErrors);
    printRow('Remaining rows in jobs', (string) $remaining);
    printRow('Archived failed jobs', (string) $archived);
    printRow('Worker errors', (string) $workerErrors);
    printRow('Result', $passed ? 'PASS' : 'FAIL');
    echo PHP_EOL;

    return $passed ? 0 : 1;
}

function runCoordinator(): int
{
    $tempRoot = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'walq-bench-' . getmypid() . '-' . bin2hex(random_bytes(4));

    try {
        return executeBenchmark($tempRoot);
    } finally {
        removeDirectory($tempRoot);
    }
}

if (($argv[1] ?? '') === '--worker') {
    $workerId = $argv[3] ?? 'worker';

    try {
        $summary = runWorker($argv[2] ?? '', $workerId);
    } catch (Throwable $failure) {
        $summary = [
            'worker' => $workerId,
            'processed' => 0,
            'busy_errors' => isBusyFailure($failure) ? 1 : 0,
            'errors' => 1,
            'ack_failures' => 0,
        ];
        fwrite(STDERR, sprintf('[%s] fatal: %s%s', $workerId, $failure->getMessage(), PHP_EOL));
    }

    echo json_encode($summary, JSON_UNESCAPED_SLASHES) . PHP_EOL;
    exit($summary['errors'] > 0 ? 1 : 0);
}

try {
    exit(runCoordinator());
} catch (Throwable $failure) {
    fwrite(STDERR, sprintf('Benchmark failed: %s%s', $failure->getMessage(), PHP_EOL));
    exit(1);
}
