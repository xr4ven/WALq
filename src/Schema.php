<?php

declare(strict_types=1);

namespace SqliteAntilockQueue;

use PDO;

final class Schema
{
    private const JOBS_TABLE = <<<'SQL'
        CREATE TABLE IF NOT EXISTS jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_type TEXT NOT NULL,
            payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running')),
            priority INTEGER NOT NULL DEFAULT 0,
            available_at INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            worker_id TEXT,
            lease_until INTEGER,
            fencing_token INTEGER NOT NULL DEFAULT 0,
            dedupe_key TEXT UNIQUE,
            created_at INTEGER NOT NULL
        )
        SQL;

    private const CLAIM_INDEX = 'CREATE INDEX IF NOT EXISTS jobs_claim_index ON jobs (status, available_at, priority, id)';

    private const FAILED_JOBS_TABLE = <<<'SQL'
        CREATE TABLE IF NOT EXISTS failed_jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id INTEGER NOT NULL,
            job_type TEXT NOT NULL,
            payload TEXT NOT NULL,
            priority INTEGER NOT NULL,
            attempts INTEGER NOT NULL,
            worker_id TEXT,
            fencing_token INTEGER NOT NULL,
            dedupe_key TEXT,
            created_at INTEGER NOT NULL,
            error TEXT NOT NULL,
            failed_at INTEGER NOT NULL
        )
        SQL;

    private function __construct()
    {
    }

    public static function migrate(PDO $pdo): void
    {
        Connection::immediate($pdo, static function (PDO $pdo): void {
            $pdo->exec(self::JOBS_TABLE);
            $pdo->exec(self::FAILED_JOBS_TABLE);
            $pdo->exec(self::CLAIM_INDEX);
        });
    }
}
