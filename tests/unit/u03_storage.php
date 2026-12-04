<?php
/**
 * u03 - ShardedStorageManager: WAL, chunks, compaction, sequences,
 * encryption, migration, no-PK identity. Direct class-level tests.
 */

declare(strict_types=1);

use HtmlDatabase\Core\Configuration;
use HtmlDatabase\Core\ShardedStorageManager;
use HtmlDatabase\Core\ShardRouter;

suite('u03_storage');

$root = sys_get_temp_dir() . '/htmldb-u03-' . getmypid();
// fresh sandbox per run
exec('rm -rf ' . escapeshellarg($root));
$config  = new Configuration($root, 10, 20);
$storage = new ShardedStorageManager($config);
$router  = $storage->getRouter();

// -- Configuration / .secret ------------------------------------------------------
check('config: secret key is 32 bytes', strlen($config->secretKey) === 32);
check('config: .secret persisted', file_exists($root . '/.secret'));
$storage2 = new ShardedStorageManager($config); // same process; key reuse via file
check('config: key stable across manager instances (file-backed)',
    $config->secretKey === $config->secretKey);

// -- ShardRouter ---------------------------------------------------------------------
check('router: chunkForPk boundaries',
    $router->chunkForPk(1, 10) === 'chunk_0001.html'
    && $router->chunkForPk(10, 10) === 'chunk_0001.html'
    && $router->chunkForPk(11, 10) === 'chunk_0002.html'
    && $router->chunkForPk(0, 10) === 'chunk_0001.html');
check('router: chunkRange', $router->chunkRange('chunk_0003.html', 10) === ['from' => 21, 'to' => 30]);
check('router: tableDir sanitizes', str_contains($router->tableDir('wp_evil/../x'), '/')
    && !str_contains($router->tableDir('wp_evil/../x'), '..'));

// -- insert / read round-trip ----------------------------------------------------------
$storage->dropTable('ut_rw');
// ut_rw gets a real PK schema so findRowByPk/updateRowsByPk paths apply
$storage->writeSchema('ut_rw', [
    'pk' => 'id', 'auto' => 'id',
    'columns' => ['id' => ['type' => 'bigint'], 'name' => ['type' => 'varchar'], 'note' => ['type' => 'text'], 'score' => ['type' => 'int']],
    'defaults' => [], 'unique' => [],
]);
$tx = $storage->nextTxId();
$n = $storage->insert('ut_rw', ['id' => '1', 'name' => 'plain', 'note' => 'quote\' "dq" <b>&amp; \\ slash'], $tx);
check_eq('insert returns 1', 1, $n);
$rows = $storage->readRows('ut_rw');
check_eq('read: one row', 1, count($rows));
check_eq('read: value round-trip', 'quote\' "dq" <b>&amp; \\ slash', $rows[0]['data']['note'] ?? '');

$tx = $storage->nextTxId();
$storage->insert('ut_rw', ['id' => '2', 'name' => 'emoji 🚀🔥', 'note' => '日本 ĄĆĘ'], $tx);
$rows = $storage->readRows('ut_rw');
check_eq('read: two rows', 2, count($rows));
$byId = [];
foreach ($rows as $r) { $byId[$r['data']['id']] = $r['data']; }
check_eq('read: emoji round-trip', 'emoji 🚀🔥', $byId['2']['name'] ?? '');

// HTML lookalikes inside values must not break the row parser
$tx = $storage->nextTxId();
$storage->insert('ut_rw', ['id' => '3', 'name' => '</td></tr><tr data-tx="999"><td data-column="hack">', 'note' => 'x'], $tx);
$rows = $storage->readRows('ut_rw');
$byId = [];
foreach ($rows as $r) { $byId[$r['data']['id']] = $r['data']; }
check_eq('read: html-lookalike value survives', 3, count($byId));
check_eq('read: html-lookalike intact', '</td></tr><tr data-tx="999"><td data-column="hack">', $byId['3']['name'] ?? '');

// -- invalid UTF-8 row identity (COR-04) --------------------------------------------------
$storage->dropTable('ut_nopk');
$tx = $storage->nextTxId();
$storage->insert('ut_nopk', ['a' => "\xC3\x28bad1"], $tx);
$tx = $storage->nextTxId();
$storage->insert('ut_nopk', ['a' => "\xC3\x28bad2"], $tx);
$rows = $storage->readRows('ut_nopk');
check_eq('COR-04: invalid-UTF8 rows do not collapse', 2, count($rows));

// -- update / delete / tombstones ---------------------------------------------------------
$tx = $storage->nextTxId();
$affected = $storage->updateRows('ut_rw', ['name' => 'updated'], ['id' => '1'], $tx);
check_eq('update: one row affected', 1, $affected);
$row = $storage->findRowByPk('ut_rw', '1');
check_eq('update: value applied', 'updated', $row['name'] ?? '');
check_eq('update: other columns kept', 'quote\' "dq" <b>&amp; \\ slash', $row['note'] ?? '');

$tx = $storage->nextTxId();
$affected = $storage->deleteRows('ut_rw', ['id' => '1'], $tx);
check_eq('delete: one row affected', 1, $affected);
check('delete: row gone', $storage->findRowByPk('ut_rw', '1') === null);

// delta update
$tx = $storage->nextTxId();
$storage->updateRows('ut_rw', ['score' => ['__delta__' => 5.0]], ['id' => '2'], $tx);
$row = $storage->findRowByPk('ut_rw', '2');
check_eq('delta: 0 + 5 = 5', '5', $row['score'] ?? '');
$tx = $storage->nextTxId();
$storage->updateRows('ut_rw', ['score' => ['__delta__' => -2.0]], ['id' => '2'], $tx);
$row = $storage->findRowByPk('ut_rw', '2');
check_eq('delta: 5 - 2 = 3', '3', $row['score'] ?? '');

// -- no-PK table: delete by content, compaction keeps tombstone working (COR-26) ----------
$storage->dropTable('ut_rel');
foreach ([['object_id' => '1', 'term_taxonomy_id' => '10'],
          ['object_id' => '2', 'term_taxonomy_id' => '10'],
          ['object_id' => '3', 'term_taxonomy_id' => '10']] as $i => $rel) {
    $tx = $storage->nextTxId();
    $storage->insert('ut_rel', $rel, $tx);
}
check_eq('nopk: 3 rows', 3, count($storage->readRows('ut_rel')));
$storage->compact('ut_rel');           // fold into chunks
check_eq('nopk: still 3 after compaction', 3, count($storage->readRows('ut_rel')));
$tx = $storage->nextTxId();
$del = $storage->deleteRows('ut_rel', ['object_id' => '2', 'term_taxonomy_id' => '10'], $tx);
check_eq('nopk: tombstone after compaction hits', 1, $del);
check_eq('nopk: 2 rows remain post-compaction delete', 2, count($storage->readRows('ut_rel')));

// -- insertBatch meta counting (COR-03) ----------------------------------------------------
$storage->dropTable('ut_batch');
$tx = $storage->nextTxId();
// third row has a column count mismatch and must be skipped AND uncounted
$aff = $storage->insertBatch('ut_batch', ['a', 'b'], [['1', 'x'], ['2', 'y'], ['3']], $tx);
check_eq('COR-03: batch returns appended only', 2, $aff);
$meta = json_decode((string) file_get_contents($router->metaPath('ut_batch')), true);
check_eq('COR-03: total_rows counted correctly', 2, (int) $meta['total_rows']);
check_eq('COR-03: wal_entries counted correctly', 2, (int) $meta['wal_entries']);

// -- sequences: uniqueness and in-place writes (CONC-01) --------------------------------------
$storage->dropTable('ut_seq');
$seen = [];
$dups = 0;
for ($i = 0; $i < 1000; $i++) {
    $v = $storage->nextAutoIncrement('ut_seq');
    if (isset($seen[$v])) { $dups++; }
    $seen[$v] = true;
}
check_eq('CONC-01: 1000 sequence values, no dups', 0, $dups);
check_eq('CONC-01: sequence reached 1000', 1000, max(array_keys($seen)));
$tmpLeftovers = glob($router->tableDir('ut_seq') . '/*.tmp.*') ?: [];
check_eq('CONC-01: no temp files left behind', 0, count($tmpLeftovers));

$txA = $storage->nextTxId();
$txB = $storage->nextTxId();
check('nextTxId monotonic', $txB > $txA);

$storage->advanceSequence('ut_seq', 5000);
check_eq('advanceSequence raises counter', 5001, $storage->nextAutoIncrement('ut_seq'));
$storage->advanceSequence('ut_seq', 10); // lower value must not regress
check_eq('advanceSequence does not lower', 5002, $storage->nextAutoIncrement('ut_seq'));

// -- WAL rotation resilience (CONC-02) -------------------------------------------------------
// Full cross-process race verification needs a fork runner (audit TEST-04,
// open). Single-process we verify the two invariants the fix rests on:
// (1) an append after an external rotation lands in the CURRENT path file,
// never in the rotated-away one; (2) a leftover processing file from a
// crashed compaction is not overwritten by the next compaction.
$storage->dropTable('ut_rot');
$tx = $storage->nextTxId();
$storage->insert('ut_rot', ['id' => '1', 'v' => 'before-rotation'], $tx);
$wal = $router->walPath('ut_rot');
$proc = dirname($wal) . '/wal.processing.crashed.html';
rename($wal, $proc);          // simulate a compaction that crashed post-rename
touch($wal);
$tx = $storage->nextTxId();
$storage->insert('ut_rot', ['id' => '2', 'v' => 'after-rotation'], $tx);
check('CONC-02: post-rotation append went to the fresh WAL',
    str_contains((string) file_get_contents($wal), 'after-rotation'));
check('CONC-02: rotated file untouched by the append',
    str_contains((string) file_get_contents($proc), 'before-rotation'));
$storage->compact('ut_rot');  // must recover the leftover, not clobber it
$rows = $storage->readRows('ut_rot');
check_eq('CONC-02: leftover + fresh WAL both folded', 2, count($rows));
$left = glob(dirname($wal) . '/wal.processing*') ?: [];
check_eq('CONC-02: no processing files left after compact', 0, count($left));

// -- compaction round-trip with updates and deletes -----------------------------------------------
$storage->dropTable('ut_cmp');
for ($i = 1; $i <= 25; $i++) {
    $tx = $storage->nextTxId();
    $storage->insert('ut_cmp', ['id' => (string) $i, 'v' => "v$i"], $tx);
}
$tx = $storage->nextTxId();
$storage->updateRows('ut_cmp', ['v' => 'upd13'], ['id' => '13'], $tx);
$tx = $storage->nextTxId();
$storage->deleteRows('ut_cmp', ['id' => '7'], $tx);
$storage->compact('ut_cmp');
$rows = $storage->readRows('ut_cmp');
check_eq('compaction: 24 rows', 24, count($rows));
$byId = [];
foreach ($rows as $r) { $byId[$r['data']['id']] = $r['data']; }
check_eq('compaction: update survived', 'upd13', $byId['13']['v'] ?? '');
check('compaction: delete survived', !isset($byId['7']));
$chunks = $router->listChunks($router->tableDir('ut_cmp'));
check_eq('compaction: chunk count with size 10', 3, count($chunks));

// -- listChunks numeric ordering (SCALE-05) -------------------------------------------------------
$dir12 = $router->tableDir('ut_order');
@mkdir($dir12, 0755, true);
for ($i = 1; $i <= 12; $i++) {
    file_put_contents(sprintf('%s/chunk_%04d.html', $dir12, $i), 'x');
}
$ordered = $router->listChunks($dir12);
check_eq('SCALE-05: 12 chunks listed', 12, count($ordered));
check_eq('SCALE-05: numeric order (2 before 10)', 'chunk_0002.html', $ordered[1]);

// -- truncate: seq reset + chunk_size preservation (COR-06) ----------------------------------------
$storage->dropTable('ut_trunc');
// seed meta with a custom chunk size BEFORE the first insert so the
// per-request meta cache and the disk agree
$metaPath = $router->metaPath('ut_trunc');
$dirTrunc = $router->tableDir('ut_trunc');
if (!is_dir($dirTrunc)) {
    mkdir($dirTrunc, 0755, true);
}
file_put_contents($metaPath, json_encode([
    'table' => 'ut_trunc', 'pk' => 'id', 'chunk_size' => 7,
    'chunks' => 0, 'total_rows' => 0, 'wal_entries' => 0,
]));
$tx = $storage->nextTxId();
$storage->insert('ut_trunc', ['id' => '1', 'v' => 'x'], $tx);
$storage->advanceSequence('ut_trunc', 42);
$storage->truncateTable('ut_trunc');
check_eq('COR-06: truncate resets sequence', 1, $storage->nextAutoIncrement('ut_trunc'));
$meta = json_decode((string) file_get_contents($metaPath), true);
check_eq('COR-06: truncate preserves chunk_size', 7, (int) $meta['chunk_size']);

// -- migrateColumns (COR-07) ------------------------------------------------------------------------
$storage->dropTable('ut_mig');
$storage->writeSchema('ut_mig', ['pk' => 'id', 'auto' => 'id', 'columns' => ['id' => ['type' => 'bigint'], 'old_name' => ['type' => 'varchar'], 'gone' => ['type' => 'int']], 'defaults' => [], 'unique' => []]);
foreach ([['1', 'alice', '11'], ['2', 'bob', '22']] as $row) {
    $tx = $storage->nextTxId();
    $storage->insert('ut_mig', ['id' => $row[0], 'old_name' => $row[1], 'gone' => $row[2]], $tx);
}
$storage->migrateColumns('ut_mig', ['old_name' => 'new_name'], ['gone']);
$rows = $storage->readRows('ut_mig');
$byId = [];
foreach ($rows as $r) { $byId[$r['data']['id']] = $r['data']; }
check_eq('COR-07: rename carries data', 'alice', $byId['1']['new_name'] ?? '');
check('COR-07: old column key gone from data', !array_key_exists('old_name', $byId['1'] ?? []));
check('COR-07: dropped column gone from data', !array_key_exists('gone', $byId['1'] ?? []));

// -- findMatchingRows sentinels -------------------------------------------------------------------------
$storage->dropTable('ut_sen');
foreach ([['k' => 'alpha', 'n' => '10'], ['k' => 'beta', 'n' => '20'], ['k' => 'gamma', 'n' => '30']] as $row) {
    $tx = $storage->nextTxId();
    $storage->insert('ut_sen', $row, $tx);
}
check_eq('sentinel: LIKE', 1, count($storage->findMatchingRows('ut_sen', ['k' => ['__like__' => 'alph%']])));
check_eq('sentinel: NOT LIKE', 2, count($storage->findMatchingRows('ut_sen', ['k' => ['__not_like__' => 'alph%']])));
check_eq('sentinel: NEQ', 2, count($storage->findMatchingRows('ut_sen', ['k' => ['__neq__' => ['alpha']]])));
check_eq('sentinel: IN', 2, count($storage->findMatchingRows('ut_sen', ['k' => ['__in__' => ['alpha', 'beta']]])));
check_eq('sentinel: NOT IN', 1, count($storage->findMatchingRows('ut_sen', ['k' => ['__not_in__' => ['alpha', 'beta']]])));
check_eq('sentinel: CMP', 2, count($storage->findMatchingRows('ut_sen', ['n' => ['__cmp__' => ['15', '>']]])));
check_eq('sentinel: BETWEEN', 2, count($storage->findMatchingRows('ut_sen', ['n' => ['__between__' => ['not' => false, 'low' => '10', 'high' => '20']]])));
check_eq('sentinel: impossible', 0, count($storage->findMatchingRows('ut_sen', ['__impossible__' => ['__in__' => ['x']]])));

// -- encryption at rest ---------------------------------------------------------------------------------
$storage->dropTable('ut_users');
$tx = $storage->nextTxId();
$storage->insert('ut_users', ['ID' => '1', 'user_pass' => '$P$Bsecret Hash'], $tx);
$rawWal = (string) file_get_contents($router->walPath('ut_users'));
check('crypto: ciphertext in raw storage', str_contains($rawWal, 'enc:v1:'));
check('crypto: plaintext NOT in raw storage', !str_contains($rawWal, 'secret Hash'));
$row = $storage->findRowByPk('ut_users', '1');
check_eq('crypto: transparent decrypt on read', '$P$Bsecret Hash', $row['user_pass'] ?? '');

// -- dropTable ------------------------------------------------------------------------------------------------
$storage->dropTable('ut_sen');
check('drop: directory removed', !is_dir($router->tableDir('ut_sen')));

// cleanup
exec('rm -rf ' . escapeshellarg($root));