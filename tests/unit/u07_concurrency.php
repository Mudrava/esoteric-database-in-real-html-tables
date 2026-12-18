<?php
/**
 * u07 - Cross-process storage concurrency checks.
 */

declare(strict_types=1);

use HtmlDatabase\Core\Configuration;
use HtmlDatabase\Core\ShardedStorageManager;

suite('u07_concurrency');

if (!function_exists('pcntl_fork')) {
    check('pcntl fork is available', false);
} else {
    $root = sys_get_temp_dir() . '/htmldb-u07-' . getmypid();
    exec('rm -rf ' . escapeshellarg($root));
    $config = new Configuration($root, 10, 10);
    $storage = new ShardedStorageManager($config);
    $storage->writeSchema('concurrent_rows', [
        'pk' => 'id', 'auto' => 'id',
        'columns' => ['id' => ['type' => 'bigint'], 'v' => ['type' => 'text']],
        'defaults' => [], 'unique' => [],
    ]);

    $workers = 4;
    $perWorker = 25;
    $children = [];
    for ($worker = 0; $worker < $workers; $worker++) {
        $pid = pcntl_fork();
        if ($pid === -1) {
            check('fork worker ' . $worker, false);
            break;
        }
        if ($pid === 0) {
            try {
                $childStorage = new ShardedStorageManager(new Configuration($root, 10, 10));
                for ($i = 0; $i < $perWorker; $i++) {
                    $id = $childStorage->nextAutoIncrement('concurrent_rows');
                    $tx = $childStorage->nextTxId();
                    $childStorage->insert('concurrent_rows', ['id' => (string) $id, 'v' => "w{$worker}-{$i}"], $tx);
                }
                exit(0);
            } catch (Throwable $e) {
                file_put_contents($root . '/child-error-' . getmypid(), $e->getMessage());
                exit(1);
            }
        }
        $children[] = $pid;
    }

    $failedWorkers = 0;
    foreach ($children as $pid) {
        pcntl_waitpid($pid, $status);
        if (!pcntl_wifexited($status) || pcntl_wexitstatus($status) !== 0) {
            $failedWorkers++;
        }
    }
    check_eq('all concurrent workers finish', 0, $failedWorkers);

    $rows = $storage->readRows('concurrent_rows');
    check_eq('concurrent inserts are all visible', $workers * $perWorker, count($rows));
    $ids = [];
    $txIds = [];
    foreach ($rows as $row) {
        $ids[$row['data']['id']] = true;
        $txIds[$row['tx']] = true;
    }
    check_eq('concurrent auto increment values are unique', $workers * $perWorker, count($ids));
    check_eq('concurrent global TX values are unique', $workers * $perWorker, count($txIds));

    $meta = json_decode((string) file_get_contents($config->basePath . '/concurrent_rows/_meta.json'), true);
    check_eq('concurrent metadata total rows', $workers * $perWorker, (int) ($meta['total_rows'] ?? -1));
    $walRaw = (string) file_get_contents($config->basePath . '/concurrent_rows/wal.html');
    $expectedWalEntries = substr_count($walRaw, 'data-op=');
    check_eq('concurrent metadata matches the remaining WAL', $expectedWalEntries, (int) ($meta['wal_entries'] ?? -1));
    $errors = glob($root . '/child-error-*') ?: [];
    check_eq('no worker exceptions', 0, count($errors));
    exec('rm -rf ' . escapeshellarg($root));
}
