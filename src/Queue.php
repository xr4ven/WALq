<?php

declare(strict_types=1);

namespace SqliteAntilockQueue;

use PDO;

final class Queue
{
    private const INSERT_JOB = <<<'SQL'
        INSERT INTO jobs (job_type, payload, status, priority, available_at, attempts, fencing_token, dedupe_key, created_at)
        VALUES (:job_type, :payload, 'pending', :priority, :available_at, 0, 0, :dedupe_key, :created_at)
        ON CONFLICT (dedupe_key) DO NOTHING
        SQL;

    private const CLAIM_JOB = <<<'SQL'
        UPDATE jobs
           SET status = 'running',
               worker_id = :worker_id,
               lease_until = :lease_until,
               attempts = attempts + 1,
               fencing_token = fencing_token + 1
         WHERE id = (
               SELECT id
                 FROM jobs
                WHERE (status = 'pending' AND available_at <= :now_pending)
                   OR (status = 'running' AND lease_until <= :now_running)
                ORDER BY priority DESC, available_at ASC, id ASC
                LIMIT 1
         )
        RETURNING *
        SQL;

    private const ACK_JOB = 'DELETE FROM jobs WHERE id = :id AND worker_id = :worker_id AND fencing_token = :fencing_token';

    private const FIND_CLAIMED_JOB = 'SELECT * FROM jobs WHERE id = :id AND worker_id = :worker_id AND fencing_token = :fencing_token';

    private const REQUEUE_JOB = <<<'SQL'
        UPDATE jobs
           SET status = 'pending',
               available_at = :available_at,
               worker_id = NULL,
               lease_until = NULL
         WHERE id = :id
        SQL;

    private const ARCHIVE_JOB = <<<'SQL'
        INSERT INTO failed_jobs (job_id, job_type, payload, priority, attempts, worker_id, fencing_token, dedupe_key, created_at, error, failed_at)
        VALUES (:job_id, :job_type, :payload, :priority, :attempts, :worker_id, :fencing_token, :dedupe_key, :created_at, :error, :failed_at)
        SQL;

    private const DELETE_JOB = 'DELETE FROM jobs WHERE id = :id';

    private function __construct(private readonly PDO $pdo)
    {
    }

    public static function open(string $dbPath): self
    {
        $pdo = Connection::connect($dbPath);
        Schema::migrate($pdo);

        return new self($pdo);
    }

    public function push(
        string $jobType,
        array $payload,
        int $priority = 0,
        int $delaySeconds = 0,
        ?string $dedupeKey = null
    ): ?int {
        $now = time();
        $availableAt = $now + max(0, $delaySeconds);
        $encodedPayload = json_encode($payload, JSON_THROW_ON_ERROR);

        return Connection::immediate($this->pdo, static function (PDO $pdo) use ($jobType, $encodedPayload, $priority, $availableAt, $dedupeKey, $now): ?int {
            $statement = $pdo->prepare(self::INSERT_JOB);
            $statement->execute([
                'job_type' => $jobType,
                'payload' => $encodedPayload,
                'priority' => $priority,
                'available_at' => $availableAt,
                'dedupe_key' => $dedupeKey,
                'created_at' => $now,
            ]);

            if ($statement->rowCount() === 0) {
                return null;
            }

            return (int) $pdo->lastInsertId();
        });
    }

    public function claim(string $workerId, int $leaseSeconds = 30): ?array
    {
        $now = time();
        $leaseUntil = $now + max(0, $leaseSeconds);

        return Connection::immediate($this->pdo, static function (PDO $pdo) use ($workerId, $leaseUntil, $now): ?array {
            $statement = $pdo->prepare(self::CLAIM_JOB);
            $statement->execute([
                'worker_id' => $workerId,
                'lease_until' => $leaseUntil,
                'now_pending' => $now,
                'now_running' => $now,
            ]);
            $job = $statement->fetch(PDO::FETCH_ASSOC);

            return $job === false ? null : $job;
        });
    }

    public function ack(int $jobId, string $workerId, int $fencingToken): bool
    {
        return Connection::immediate($this->pdo, static function (PDO $pdo) use ($jobId, $workerId, $fencingToken): bool {
            $statement = $pdo->prepare(self::ACK_JOB);
            $statement->execute([
                'id' => $jobId,
                'worker_id' => $workerId,
                'fencing_token' => $fencingToken,
            ]);

            return $statement->rowCount() === 1;
        });
    }

    public function fail(
        int $jobId,
        string $workerId,
        int $fencingToken,
        string $error,
        int $maxAttempts = 3,
        int $retryDelaySeconds = 10
    ): bool {
        $now = time();

        return Connection::immediate($this->pdo, static function (PDO $pdo) use ($jobId, $workerId, $fencingToken, $error, $maxAttempts, $retryDelaySeconds, $now): bool {
            $selection = $pdo->prepare(self::FIND_CLAIMED_JOB);
            $selection->execute([
                'id' => $jobId,
                'worker_id' => $workerId,
                'fencing_token' => $fencingToken,
            ]);
            $job = $selection->fetch(PDO::FETCH_ASSOC);

            if ($job === false) {
                return false;
            }

            if ((int) $job['attempts'] < $maxAttempts) {
                $requeue = $pdo->prepare(self::REQUEUE_JOB);
                $requeue->execute([
                    'available_at' => $now + max(0, $retryDelaySeconds),
                    'id' => $jobId,
                ]);

                return true;
            }

            $archive = $pdo->prepare(self::ARCHIVE_JOB);
            $archive->execute([
                'job_id' => (int) $job['id'],
                'job_type' => $job['job_type'],
                'payload' => $job['payload'],
                'priority' => (int) $job['priority'],
                'attempts' => (int) $job['attempts'],
                'worker_id' => $job['worker_id'],
                'fencing_token' => (int) $job['fencing_token'],
                'dedupe_key' => $job['dedupe_key'],
                'created_at' => (int) $job['created_at'],
                'error' => $error,
                'failed_at' => $now,
            ]);

            $deletion = $pdo->prepare(self::DELETE_JOB);
            $deletion->execute(['id' => $jobId]);

            return true;
        });
    }
}
