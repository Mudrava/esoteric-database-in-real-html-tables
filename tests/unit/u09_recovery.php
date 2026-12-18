<?php
/**
 * u09_recovery - Crash recovery regressions.
 */

declare(strict_types=1);

use HtmlDatabase\Core\Configuration;
use HtmlDatabase\Core\ShardedStorageManager;

suite('u09_recovery');

$root = sys_get_temp_dir() . '/htmldb-u09-recovery-' . getmypid();
exec('rm -rf ' . escapeshellarg($root));
$config = new Configuration($root, 10, 1000);
$storage = new ShardedStorageManager($config);
$router = $storage->getRouter();
$storage->writeSchema('recovery', [
    'pk' => 'id', 'auto' => 'id',
    'columns' => ['id' => ['type' => 'bigint'], 'v' => ['type' => 'text']],
    'defaults' => [], 'unique' => [],
]);
$storage->insert('recovery', ['id' => '1', 'v' => 'recover me'], 1);
$wal = $router->walPath('recovery');
$processing = dirname($wal) . '/wal.processing.crashed.html';
rename($wal, $processing);
touch($wal);
$storage->compact('recovery');
check_eq('processing-only WAL is folded', 1, count($storage->readRows('recovery')));
check_eq('processing-only WAL creates a chunk', 1, count($router->listChunks($router->tableDir('recovery'))));
check_eq('processing files are cleaned', 0, count(glob(dirname($wal) . '/wal.processing*') ?: []));
$meta = json_decode((string) file_get_contents($router->metaPath('recovery')), true);
check_eq('recovery metadata has no pending WAL', 0, (int) ($meta['wal_entries'] ?? -1));

$storage->writeSchema('recovery_multi', [
    'pk' => 'id', 'auto' => 'id',
    'columns' => ['id' => ['type' => 'bigint'], 'v' => ['type' => 'text']],
    'defaults' => [], 'unique' => [],
]);
$storage->insert('recovery_multi', ['id' => '1', 'v' => 'new'], 20);
$storage->insert('recovery_multi', ['id' => '1', 'v' => 'old'], 10);
$multiWal = $router->walPath('recovery_multi');
rename($multiWal, dirname($multiWal) . '/wal.processing.reverse.html');
touch($multiWal);
$storage->insert('recovery_multi', ['id' => '2', 'v' => 'fresh'], 30);
$storage->compact('recovery_multi');
$multiRows = $storage->readRows('recovery_multi');
$multiById = [];
foreach ($multiRows as $row) {
    $multiById[$row['data']['id']] = $row['data']['v'];
}
check_eq('reverse TX processing WAL keeps newest value', 'new', $multiById['1'] ?? '');
check_eq('fresh WAL survives recovery compaction', 'fresh', $multiById['2'] ?? '');

$storage->writeSchema('drop_index', [
    'pk' => 'id', 'auto' => 'id',
    'columns' => ['id' => ['type' => 'bigint']],
    'defaults' => [], 'unique' => [],
]);
$storage->insert('drop_index', ['id' => '1'], 1);
$storage->dropTable('drop_index');
$rootIndex = (string) file_get_contents($config->basePath . '/_index.html');
check('drop rebuilds root index', !str_contains($rootIndex, 'drop_index'));

$storage->writeSchema('truncate_recovery', [
    'pk' => 'id', 'auto' => 'id',
    'columns' => ['id' => ['type' => 'bigint'], 'v' => ['type' => 'text']],
    'defaults' => [], 'unique' => [],
]);
$storage->insert('truncate_recovery', ['id' => '1', 'v' => 'old'], 1);
$truncateWal = $router->walPath('truncate_recovery');
rename($truncateWal, dirname($truncateWal) . '/wal.processing.truncate.html');
$storage->truncateTable('truncate_recovery');
$storage->insert('truncate_recovery', ['id' => '2', 'v' => 'new'], 2);
$storage->compact('truncate_recovery');
$truncateRows = $storage->readRows('truncate_recovery');
check_eq('truncate removes processing WAL data', 1, count($truncateRows));
check_eq('truncate keeps only new row', 'new', $truncateRows[0]['data']['v'] ?? '');
exec('rm -rf ' . escapeshellarg($root));
