<?php
/**
 * u08 - HTML viewer and chunk navigation regressions.
 */

declare(strict_types=1);

use HtmlDatabase\Core\Configuration;
use HtmlDatabase\Core\HtmlPageBuilder;
use HtmlDatabase\Core\ShardedStorageManager;

suite('u08_html');

$root = sys_get_temp_dir() . '/htmldb-u08-' . getmypid();
exec('rm -rf ' . escapeshellarg($root));
$config = new Configuration($root, 10, 1000);
$builder = new HtmlPageBuilder($config);
$index = $builder->buildIndexPage('demo', ['chunk_0001.html', 'chunk_0003.html'], 2, 0, 7);
check('index uses actual sparse chunk number', str_contains($index, 'Chunk 3'));
check('index uses persisted chunk size for ranges', str_contains($index, 'rows 15-21'));
$chunk = $builder->buildChunkPage('demo', 3, 3, '', ['id'], 15, 21, 2, 7);
check('chunk page displays persisted chunk size', str_contains($chunk, 'Chunk size: 7'));

$storage = new ShardedStorageManager($config);
$router = $storage->getRouter();
$dir = $router->tableDir('sparse');
if (!is_dir($dir)) {
    mkdir($dir, 0755, true);
}
file_put_contents($router->metaPath('sparse'), json_encode([
    'table' => 'sparse', 'pk' => 'id', 'chunk_size' => 7,
    'chunks' => 0, 'total_rows' => 0, 'wal_entries' => 0,
]));
$storage->writeSchema('sparse', [
    'pk' => 'id', 'auto' => 'id',
    'columns' => ['id' => ['type' => 'bigint'], 'v' => ['type' => 'text']],
    'defaults' => [], 'unique' => [],
]);
$storage->insert('sparse', ['id' => '1', 'v' => 'first'], 1);
$storage->insert('sparse', ['id' => '60000', 'v' => 'last'], 2);
$storage->compact('sparse');
$index = (string) file_get_contents($dir . '/_index.html');
check('compaction index keeps sparse chunk number', str_contains($index, 'Chunk 8572'));
check('compaction index keeps sparse range', str_contains($index, 'rows 59998-60004'));
$chunk = (string) file_get_contents($dir . '/chunk_8572.html');
check('compaction chunk keeps sparse range', str_contains($chunk, 'Rows 59998-60004'));
check('compaction chunk keeps persisted size', str_contains($chunk, 'Chunk size: 7'));
exec('rm -rf ' . escapeshellarg($root));
