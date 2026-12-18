<?php
/**
 * u06 - Audit regressions for unsafe parser and storage behavior.
 */

declare(strict_types=1);

use HtmlDatabase\Core\Configuration;
use HtmlDatabase\Core\ShardedStorageManager;

suite('u06_audit');

$wpdb = $GLOBALS['wpdb'];

$wpdb->query('DROP TABLE IF EXISTS ut_audit_dec');
$wpdb->query('CREATE TABLE ut_audit_dec (id bigint AUTO_INCREMENT PRIMARY KEY, val decimal(10,2), txt varchar(100))');
$wpdb->query("INSERT INTO ut_audit_dec (val, txt) VALUES (1.50, 'decimal')");
$row = $wpdb->get_row('SELECT * FROM ut_audit_dec WHERE val = 1.50', ARRAY_A);
check_eq('decimal literal is not mistaken for a table prefix', 'decimal', $row['txt'] ?? '');

$wpdb->query('DROP TABLE IF EXISTS ut_audit_in');
$wpdb->query('CREATE TABLE ut_audit_in (id bigint AUTO_INCREMENT PRIMARY KEY, txt varchar(100))');
$wpdb->query("INSERT INTO ut_audit_in (txt) VALUES (''), ('x')");
check_eq('empty string is retained in IN list', 2,
    (int) $wpdb->get_var("SELECT COUNT(*) FROM ut_audit_in WHERE txt IN ('', 'x')"));

$wpdb->query('DROP TABLE IF EXISTS ut_audit_unsupported');
$wpdb->query('CREATE TABLE ut_audit_unsupported (id bigint AUTO_INCREMENT PRIMARY KEY, txt varchar(100))');
$wpdb->query("INSERT INTO ut_audit_unsupported (txt) VALUES ('a'), ('b')");
$result = $wpdb->query("SELECT id FROM ut_audit_unsupported WHERE txt REGEXP 'a'");
check_eq('REGEXP SELECT predicate filters rows', 1, (int) $result);

$wpdb->query('DROP TABLE IF EXISTS ut_audit_assign');
$wpdb->query('CREATE TABLE ut_audit_assign (id bigint AUTO_INCREMENT PRIMARY KEY, txt varchar(100))');
$wpdb->query("INSERT INTO ut_audit_assign (txt) VALUES ('before')");
$result = $wpdb->query("UPDATE ut_audit_assign SET txt = 'changed', broken WHERE id = 1");
check('malformed UPDATE assignment fails loud', $result === false);
check_eq('malformed UPDATE does not apply a partial assignment', 'before',
    $wpdb->get_var('SELECT txt FROM ut_audit_assign WHERE id = 1'));
$result = $wpdb->query('UPDATE ut_audit_assign SET txt = UPPER(txt) WHERE id = 1');
check('unsupported UPDATE expression fails loud', $result === false);
check_eq('unsupported UPDATE expression is not stored as text', 'before',
    $wpdb->get_var('SELECT txt FROM ut_audit_assign WHERE id = 1'));

$wpdb->query("UPDATE ut_audit_assign SET txt = CASE WHEN id = 999 THEN 'wrong' ELSE txt END WHERE id = 1");
check_eq('CASE ELSE can reference the current column', 'before',
    $wpdb->get_var('SELECT txt FROM ut_audit_assign WHERE id = 1'));

$wpdb->query('DROP TABLE IF EXISTS ut_audit_bounds');
$wpdb->query('CREATE TABLE ut_audit_bounds (id bigint AUTO_INCREMENT PRIMARY KEY, score int, txt varchar(100))');
$wpdb->query("INSERT INTO ut_audit_bounds (score, txt) VALUES (5, 'low'), (15, 'mid'), (25, 'high')");
$result = $wpdb->query("UPDATE ut_audit_bounds SET txt = 'hit' WHERE score > 10 AND score < 20");
check_eq('repeated column bounds both apply', 1, (int) $result);
check_eq('only the row inside both bounds changes', 1,
    (int) $wpdb->get_var("SELECT COUNT(*) FROM ut_audit_bounds WHERE txt = 'hit' AND score = 15"));

$wpdb->query('DROP TABLE IF EXISTS ut_audit_dup');
$wpdb->query('CREATE TABLE ut_audit_dup (id bigint AUTO_INCREMENT PRIMARY KEY, val varchar(100))');
$wpdb->query("INSERT INTO ut_audit_dup (id, val) VALUES (1, 'first')");
check_eq('explicit PK insert does not report a generated insert id', 0, (int) $wpdb->insert_id);
$result = $wpdb->query("INSERT INTO ut_audit_dup (id, val) VALUES (1, 'second')");
check('ordinary duplicate PK insert fails', $result === false);
check_eq('duplicate insert does not overwrite the original', 'first',
    $wpdb->get_var('SELECT val FROM ut_audit_dup WHERE id = 1'));
check_eq('duplicate insert does not increase row count', 1,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_audit_dup'));

$wpdb->query('DROP TABLE IF EXISTS ut_audit_comp');
$wpdb->query('CREATE TABLE ut_audit_comp (a int, b int, val varchar(100), PRIMARY KEY (a, b))');
$wpdb->query("INSERT INTO ut_audit_comp (a, b, val) VALUES (1, 1, 'one'), (1, 2, 'two')");
check_eq('composite PK rows remain distinct', 2,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_audit_comp'));

$wpdb->query('DROP TABLE IF EXISTS ut_audit_pk');
$wpdb->query('CREATE TABLE ut_audit_pk (id bigint AUTO_INCREMENT PRIMARY KEY, val varchar(100))');
$wpdb->query("INSERT INTO ut_audit_pk (id, val) VALUES (1, 'before')");
$wpdb->query('UPDATE ut_audit_pk SET id = 2 WHERE id = 1');
check_eq('PK update is visible through the new key', 'before',
    $wpdb->get_var('SELECT val FROM ut_audit_pk WHERE id = 2'));
check_eq('PK update removes the old key', 0,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_audit_pk WHERE id = 1'));

$wpdb->query('DROP TABLE IF EXISTS ut_audit_odk');
$wpdb->query('CREATE TABLE ut_audit_odk (id bigint AUTO_INCREMENT PRIMARY KEY, name varchar(100) UNIQUE, val varchar(100))');
$wpdb->query("INSERT INTO ut_audit_odk (id, name, val) VALUES (1, 'same', 'old')");
$result = $wpdb->query("INSERT INTO ut_audit_odk (id, name, val) VALUES (2, 'same', 'new') ON DUPLICATE KEY UPDATE val = 'updated'");
check_eq('ON DUP checks unique keys even with explicit PK', 2, (int) $result);
check_eq('ON DUP updates the row found by unique key', 'updated',
    $wpdb->get_var("SELECT val FROM ut_audit_odk WHERE name = 'same'"));
check_eq('ON DUP unique conflict does not insert a second row', 1,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_audit_odk'));

$result = $wpdb->query("INSERT INTO ut_audit_odk (name, val) VALUES ('same', 'ignored') ON DUPLICATE KEY UPDATE val = UPPER(val)");
check('unsupported ON DUP expression fails loud', $result === false);
check_eq('unsupported ON DUP expression does not modify the row', 'updated',
    $wpdb->get_var("SELECT val FROM ut_audit_odk WHERE name = 'same'"));

$wpdb->query("REPLACE INTO ut_audit_odk (name, val) VALUES ('same', 'replaced')");
check_eq('REPLACE removes a unique key conflict', 'replaced',
    $wpdb->get_var("SELECT val FROM ut_audit_odk WHERE name = 'same'"));
check_eq('REPLACE unique conflict keeps one row', 1,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_audit_odk'));
$result = $wpdb->query("INSERT INTO ut_audit_odk (name, val) VALUES ('same', 'ignored') ON DUPLICATE KEY UPDATE val = 'final'");
check_eq('changed ON DUP update affects two rows in MySQL accounting', 2, (int) $result);
$result = $wpdb->query("INSERT INTO ut_audit_odk (name, val) VALUES ('same', 'ignored') ON DUPLICATE KEY UPDATE val = 'final'");
check_eq('unchanged ON DUP update affects zero rows', 0, (int) $result);
$result = $wpdb->query("INSERT INTO ut_audit_odk (name, val) VALUES ('same', 'mixed'), ('new', 'inserted') ON DUPLICATE KEY UPDATE val = VALUES(val)");
check_eq('mixed ON DUP insert and update counts both operations', 3, (int) $result);

$wpdb->query('DROP TABLE IF EXISTS ut_audit_unique_only');
$wpdb->query('CREATE TABLE ut_audit_unique_only (name varchar(100) UNIQUE, val varchar(100))');
$wpdb->query("INSERT INTO ut_audit_unique_only (name, val) VALUES ('same', 'old')");
$result = $wpdb->query("INSERT INTO ut_audit_unique_only (name, val) VALUES ('same', 'new') ON DUPLICATE KEY UPDATE val = 'updated'");
check_eq('ON DUP works without a primary key', 2, (int) $result);
check_eq('ON DUP without PK updates the unique row', 'updated',
    $wpdb->get_var("SELECT val FROM ut_audit_unique_only WHERE name = 'same'"));
check_eq('ON DUP without PK keeps one row', 1,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_audit_unique_only'));

$wpdb->query('DROP TABLE IF EXISTS ut_audit_comp_odk');
$wpdb->query('CREATE TABLE ut_audit_comp_odk (a int, b int, val varchar(100), PRIMARY KEY (a, b))');
$wpdb->query("INSERT INTO ut_audit_comp_odk (a, b, val) VALUES (1, 1, 'old')");
$result = $wpdb->query("INSERT INTO ut_audit_comp_odk (a, b, val) VALUES (1, 1, 'new') ON DUPLICATE KEY UPDATE val = 'updated'");
check_eq('ON DUP works with a composite PK', 2, (int) $result);
check_eq('ON DUP composite PK updates the row', 'updated',
    $wpdb->get_var('SELECT val FROM ut_audit_comp_odk WHERE a = 1 AND b = 1'));
check_eq('ON DUP composite PK keeps one row', 1,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_audit_comp_odk'));

$wpdb->query('DROP TABLE IF EXISTS ut_audit_no_columns');
$wpdb->query('CREATE TABLE ut_audit_no_columns (id bigint AUTO_INCREMENT PRIMARY KEY, val varchar(100))');
$result = $wpdb->query("INSERT INTO ut_audit_no_columns VALUES (NULL, 'without columns')");
check('INSERT without column list is supported', $result === 1);
check_eq('INSERT without column list uses schema order', 'without columns',
    $wpdb->get_var('SELECT val FROM ut_audit_no_columns'));

$wpdb->query('DROP TABLE IF EXISTS ut_audit_clauses');
$wpdb->query('CREATE TABLE ut_audit_clauses (id bigint AUTO_INCREMENT PRIMARY KEY, val int)');
$wpdb->query('INSERT INTO ut_audit_clauses (val) VALUES (1), (2)');
$result = $wpdb->query('SELECT id FROM ut_audit_clauses ORDER BY val + 1');
check('unsupported ORDER BY expression fails loud', $result === false);
$result = $wpdb->query('SELECT id FROM ut_audit_clauses HAVING val > 1');
check('unsupported HAVING expression fails loud', $result === false);

$auditRoot = sys_get_temp_dir() . '/htmldb-u06-' . getmypid();
exec('rm -rf ' . escapeshellarg($auditRoot));
$auditStorage = new ShardedStorageManager(new Configuration($auditRoot, 10, 1000));
$auditStorage->writeSchema('audit_tx', [
    'pk' => 'id', 'auto' => 'id',
    'columns' => ['id' => ['type' => 'bigint'], 'v' => ['type' => 'text']],
    'defaults' => [], 'unique' => [],
]);
$auditStorage->insert('audit_tx', ['id' => '1', 'v' => 'initial'], 1);
$auditStorage->updateRows('audit_tx', ['v' => 'new'], ['id' => '1'], 20);
$auditStorage->updateRows('audit_tx', ['v' => 'old'], ['id' => '1'], 10);
$auditRows = $auditStorage->readRows('audit_tx');
check_eq('WAL replay uses transaction order not file order', 'new', $auditRows[0]['data']['v'] ?? '');
exec('rm -rf ' . escapeshellarg($auditRoot));

foreach (['ut_audit_dec', 'ut_audit_in', 'ut_audit_unsupported', 'ut_audit_assign',
    'ut_audit_bounds', 'ut_audit_dup', 'ut_audit_comp', 'ut_audit_pk', 'ut_audit_odk',
    'ut_audit_no_columns', 'ut_audit_clauses', 'ut_audit_unique_only', 'ut_audit_comp_odk'] as $table) {
    $wpdb->query("DROP TABLE IF EXISTS $table");
}
