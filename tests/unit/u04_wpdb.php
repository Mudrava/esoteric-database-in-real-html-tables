<?php
/**
 * u04 - End-to-end through HtmlDatabase_WPDB::query(): the SQL surface
 * WordPress actually exercises, plus the negative (fail-loud) cases.
 */

declare(strict_types=1);

suite('u04_wpdb');

$wpdb = $GLOBALS['wpdb'];

// fixture table ------------------------------------------------------------------
$wpdb->query('DROP TABLE IF EXISTS ut_w');
$wpdb->query('CREATE TABLE ut_w (
    id bigint unsigned NOT NULL AUTO_INCREMENT,
    name varchar(100) NOT NULL,
    status varchar(20) NOT NULL DEFAULT \'draft\',
    score int NOT NULL DEFAULT 0,
    PRIMARY KEY (id)
)');
$wpdb->query("INSERT INTO ut_w (name, status, score) VALUES ('alpha', 'live', 10)");
$wpdb->query("INSERT INTO ut_w (name) VALUES ('beta')");
$wpdb->query("INSERT INTO ut_w (name, status, score) VALUES ('gamma', 'live', 30)");
$wpdb->query("INSERT INTO ut_w (name, status, score) VALUES ('delta', 'archived', 20)");

// -- basic projection ----------------------------------------------------------------
$r = $wpdb->get_results('SELECT id FROM ut_w WHERE status = \'live\' ORDER BY id', ARRAY_A);
check_eq('SELECT eq+order: 2 rows', 2, count($r));
check_eq('SELECT eq+order: first', '1', (string) ($r[0]['id'] ?? ''));

$r = $wpdb->get_results('SELECT * FROM ut_w WHERE name = \'beta\'', ARRAY_A);
check_eq('schema default filled (status)', 'draft', $r[0]['status'] ?? '');
check_eq('schema default filled (score)', '0', $r[0]['score'] ?? '');

// -- IN / NOT IN / BETWEEN / comparisons / LIKE / != -------------------------------------
check_eq('IN', 2, count($wpdb->get_results("SELECT id FROM ut_w WHERE name IN ('alpha','gamma')", ARRAY_A)));
check_eq('NOT IN', 2, count($wpdb->get_results("SELECT id FROM ut_w WHERE name NOT IN ('alpha','gamma')", ARRAY_A)));
check_eq('BETWEEN', 2, count($wpdb->get_results('SELECT id FROM ut_w WHERE score BETWEEN 10 AND 20', ARRAY_A)));
check_eq('>', 2, count($wpdb->get_results('SELECT id FROM ut_w WHERE score > 10', ARRAY_A)));
check_eq('LIKE', 1, count($wpdb->get_results("SELECT id FROM ut_w WHERE name LIKE 'a%'", ARRAY_A)));
check_eq('!=', 2, count($wpdb->get_results("SELECT id FROM ut_w WHERE status != 'live'", ARRAY_A)));

// -- OR groups and tautologies -----------------------------------------------------------------
check_eq('OR same column -> IN', 2, count($wpdb->get_results("SELECT id FROM ut_w WHERE name = 'alpha' OR name = 'gamma'", ARRAY_A)));
check_eq('OR mixed columns', 1, count($wpdb->get_results("SELECT id FROM ut_w WHERE name = 'alpha' OR score = 999", ARRAY_A)));
check_eq('AND of OR groups', 1, count($wpdb->get_results("SELECT id FROM ut_w WHERE (name = 'alpha' OR name = 'beta') AND status = 'live'", ARRAY_A)));
check_eq('tautology 1=1', 4, count($wpdb->get_results('SELECT id FROM ut_w WHERE 1=1', ARRAY_A)));
check_eq('contradiction 0=1', 0, count($wpdb->get_results('SELECT id FROM ut_w WHERE 0=1', ARRAY_A)));
check_eq('quoted contradiction', 0, count($wpdb->get_results("SELECT id FROM ut_w WHERE 'a'='b'", ARRAY_A)));
check_eq('quoted tautology', 4, count($wpdb->get_results("SELECT id FROM ut_w WHERE '1'='1'", ARRAY_A)));

// -- COR-02 regression: keywords inside literals ----------------------------------------------------------------
$wpdb->query("INSERT INTO ut_w (name, status, score) VALUES ('tutorial: ORDER BY x LIMIT 1', 'live', 5)");
$r = $wpdb->get_results("SELECT id FROM ut_w WHERE name = 'tutorial: ORDER BY x LIMIT 1' AND status = 'live'", ARRAY_A);
check_eq('COR-02: literal with ORDER BY/LIMIT does not truncate WHERE', 1, count($r));
$r = $wpdb->get_results("SELECT id FROM ut_w WHERE name LIKE '%LIMIT%' AND status = 'live'", ARRAY_A);
check_eq('COR-02: LIKE %LIMIT% + real condition', 1, count($r));
$wpdb->query("DELETE FROM ut_w WHERE name = 'tutorial: ORDER BY x LIMIT 1'");

// -- COR-14 regression: UNION inside a literal -------------------------------------------------------------------
$r = $wpdb->get_col("SELECT name FROM ut_w WHERE name LIKE '%UNION SELECT%'");
check_eq('COR-14: UNION word in literal is data', 0, count($r));

// -- aggregates -----------------------------------------------------------------------------
check_eq('COUNT(*)', 4, (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_w'));
check_eq('SUM', 60, (int) $wpdb->get_var('SELECT SUM(score) FROM ut_w'));
check_eq('MAX', 30, (int) $wpdb->get_var('SELECT MAX(score) FROM ut_w'));
check_eq('MIN', 0, (int) $wpdb->get_var('SELECT MIN(score) FROM ut_w'));
$avg = $wpdb->get_var('SELECT AVG(score) AS a FROM ut_w');
check_eq('AVG aliased', '15', (string) $avg);

// -- GROUP BY + HAVING ------------------------------------------------------------------------------
$r = $wpdb->get_results('SELECT status, COUNT(*) AS c FROM ut_w GROUP BY status HAVING c >= 2', ARRAY_A);
check_eq('GROUP BY+HAVING: live group', 1, count($r));
check_eq('GROUP BY+HAVING: count', '2', (string) ($r[0]['c'] ?? ''));

// -- DISTINCT ----------------------------------------------------------------------------------------------
$r = $wpdb->get_results('SELECT DISTINCT status FROM ut_w', ARRAY_A);
check_eq('DISTINCT status: 3', 3, count($r));

// -- LIMIT / OFFSET -----------------------------------------------------------------------------------------
$r = $wpdb->get_results('SELECT id FROM ut_w ORDER BY score DESC LIMIT 2', ARRAY_A);
check_eq('LIMIT 2', 2, count($r));
check_eq('ORDER DESC first is 30', '3', (string) ($r[0]['id'] ?? ''));
$r = $wpdb->get_results('SELECT id FROM ut_w ORDER BY id LIMIT 1 OFFSET 2', ARRAY_A);
check_eq('LIMIT/OFFSET', '3', (string) ($r[0]['id'] ?? ''));

// -- SQL_CALC_FOUND_ROWS / FOUND_ROWS() -------------------------------------------------------------------------
$wpdb->query('SELECT SQL_CALC_FOUND_ROWS id FROM ut_w LIMIT 2');
check_eq('FOUND_ROWS()', 4, (int) $wpdb->get_var('SELECT FOUND_ROWS()'));

// -- special SELECTs -------------------------------------------------------------------------------------------
check_eq('SELECT 1', 1, (int) $wpdb->get_var('SELECT 1'));
check('SELECT @@session', $wpdb->get_var('SELECT @@SESSION.sql_mode') !== null);
check('VERSION()', str_contains((string) $wpdb->get_var('SELECT VERSION()'), 'HtmlDB'));

// -- comments before the verb (COR-28) ----------------------------------------------------------------------------
$r = $wpdb->get_results("/* html.db hint */ SELECT id FROM ut_w WHERE status = 'live'", ARRAY_A);
check_eq('COR-28: leading comment stripped', 2, count($r));

// -- INSERT paths --------------------------------------------------------------------------------------------------
$wpdb->query("INSERT INTO ut_w (name, status, score) VALUES ('eps', 'live', 0)");
$id = (int) $wpdb->insert_id;
check('auto PK assigned', $id > 0);
$row = $wpdb->get_row($wpdb->prepare('SELECT * FROM ut_w WHERE id = %d', $id), ARRAY_A);
check_eq('roundtrip via prepare', 'eps', $row['name'] ?? '');

// COR-11: empty explicit PK becomes auto
$wpdb->query("INSERT INTO ut_w (id, name, status) VALUES ('', 'emptypk', 'live')");
$row = $wpdb->get_row("SELECT * FROM ut_w WHERE name = 'emptypk'", ARRAY_A);
check('COR-11: empty PK got generated id', ($row['id'] ?? '') !== '' && (int) $row['id'] > 0,
    var_export($row['id'] ?? null, true));

// multi-row insert
$wpdb->query("INSERT INTO ut_w (name, status) VALUES ('mr1', 'live'), ('mr2', 'live')");
check_eq('multi-row insert', 2, (int) $wpdb->get_var("SELECT COUNT(*) FROM ut_w WHERE name IN ('mr1','mr2')"));

// REPLACE
$wpdb->query("REPLACE INTO ut_w (id, name, status) VALUES ($id, 'replaced', 'live')");
$row = $wpdb->get_row("SELECT * FROM ut_w WHERE id = $id", ARRAY_A);
check_eq('REPLACE overwrote', 'replaced', $row['name'] ?? '');
check_eq('REPLACE kept single row', 1, (int) $wpdb->get_var("SELECT COUNT(*) FROM ut_w WHERE id = $id"));

// INSERT IGNORE (core lock pattern)
$wpdb->query("DELETE FROM ut_opts_lock WHERE 1=0"); // no-op guard for unknown table sanity
$wpdb->query('DROP TABLE IF EXISTS ut_opts');
$wpdb->query('CREATE TABLE ut_opts (option_id bigint unsigned AUTO_INCREMENT, option_name varchar(191) NOT NULL, option_value longtext, autoload varchar(20) DEFAULT \'yes\', PRIMARY KEY (option_id), UNIQUE KEY option_name (option_name))');
$a = $wpdb->query("INSERT IGNORE INTO ut_opts (option_name, option_value) VALUES ('lock1', 'a')");
$b = $wpdb->query("INSERT IGNORE INTO ut_opts (option_name, option_value) VALUES ('lock1', 'b')");
check_eq('INSERT IGNORE first', 1, (int) $a);
check_eq('INSERT IGNORE dup skipped', 0, (int) $b);
check_eq('INSERT IGNORE value untouched', 'a', $wpdb->get_var("SELECT option_value FROM ut_opts WHERE option_name = 'lock1'"));

// ON DUPLICATE KEY UPDATE (MySQL semantics: no conflict = plain insert)
$wpdb->query("INSERT INTO ut_opts (option_name, option_value) VALUES ('odk', 'v1')");
$wpdb->query("INSERT INTO ut_opts (option_name, option_value) VALUES ('odk', 'ignored') ON DUPLICATE KEY UPDATE option_value = 'v2'");
check_eq('ON DUP updated', 'v2', $wpdb->get_var("SELECT option_value FROM ut_opts WHERE option_name = 'odk'"));
$wpdb->query("INSERT INTO ut_opts (option_name, option_value) VALUES ('odk', 'v3') ON DUPLICATE KEY UPDATE option_value = VALUES(option_value)");
check_eq('ON DUP VALUES(col)', 'v3', $wpdb->get_var("SELECT option_value FROM ut_opts WHERE option_name = 'odk'"));
check_eq('ON DUP kept single row', 1, (int) $wpdb->get_var("SELECT COUNT(*) FROM ut_opts WHERE option_name = 'odk'"));
// first-ever insert with ON DUP and no conflict inserts as-is
$wpdb->query("INSERT INTO ut_opts (option_name, option_value) VALUES ('odk2', 'first') ON DUPLICATE KEY UPDATE option_value = 'never'");
check_eq('ON DUP no conflict = plain insert', 'first', $wpdb->get_var("SELECT option_value FROM ut_opts WHERE option_name = 'odk2'"));

// -- UPDATE paths ------------------------------------------------------------------------------------------
$wpdb->query("UPDATE ut_w SET score = score + 5 WHERE name = 'alpha'");
check_eq('delta UPDATE', '15', $wpdb->get_var("SELECT score FROM ut_w WHERE name = 'alpha'"));

$wpdb->query("UPDATE ut_w SET status = CASE WHEN name = 'beta' THEN 'live' ELSE status END WHERE name = 'beta'");
check_eq('CASE WHEN UPDATE', 'live', $wpdb->get_var("SELECT status FROM ut_w WHERE name = 'beta'"));

// COR-01: LIKE in mutation WHERE now works
$del = $wpdb->query("DELETE FROM ut_w WHERE name LIKE 'mr%'");
check_eq('COR-01: LIKE DELETE affects 2', 2, (int) $del);
$wpdb->query("INSERT INTO ut_w (name, status) VALUES ('orA', 'live'), ('orB', 'live')");
$del = $wpdb->query("DELETE FROM ut_w WHERE name = 'orA' OR name = 'orB'");
check('COR-01: OR in mutation WHERE fails loud (false)', $del === false, var_export($del, true));
check('COR-01: last_error set', str_contains((string) $wpdb->last_error, 'unsupported'), (string) $wpdb->last_error);
// and the rows were NOT touched
check_eq('COR-01: no rows destroyed by failed OR delete', 2,
    (int) $wpdb->get_var("SELECT COUNT(*) FROM ut_w WHERE name IN ('orA','orB')"));
$wpdb->query("DELETE FROM ut_w WHERE name IN ('orA','orB')");

$upd = $wpdb->query("UPDATE ut_w SET status = 'x' WHERE name = 'alpha' OR score = 0");
check('COR-01: OR in mutation UPDATE fails loud', $upd === false);

// COR-13: WHERE boundary inside a SET literal
$wpdb->query("INSERT INTO ut_w (name, status) VALUES ('where-lit', 'live')");
$wpdb->query("UPDATE ut_w SET name = 'set WHERE clause docs' WHERE name = 'where-lit'");
check_eq('COR-13: literal with WHERE in SET', 'set WHERE clause docs',
    $wpdb->get_var("SELECT name FROM ut_w WHERE name = 'set WHERE clause docs'"));

// IS NULL in mutations: an actual SQL NULL matches, empty string does not
$wpdb->query("INSERT INTO ut_w (name, score) VALUES ('nulltest', NULL)");
$wpdb->query("UPDATE ut_w SET score = 77 WHERE name = 'nulltest' AND score IS NULL");
check_eq('mutation IS NULL hits actual null', '77',
    $wpdb->get_var("SELECT score FROM ut_w WHERE name = 'nulltest'"));

// -- DDL: CHANGE / DROP COLUMN migrate data (COR-07) -------------------------------------------------------
$wpdb->query('DROP TABLE IF EXISTS ut_ddl');
$wpdb->query('CREATE TABLE ut_ddl (id bigint AUTO_INCREMENT PRIMARY KEY, old_col varchar(50), drop_col int DEFAULT 0)');
$wpdb->query("INSERT INTO ut_ddl (old_col, drop_col) VALUES ('keepme', 9)");
$wpdb->query('ALTER TABLE ut_ddl CHANGE old_col new_col varchar(50)');
$row = $wpdb->get_row('SELECT * FROM ut_ddl', ARRAY_A);
check_eq('COR-07: CHANGE carries data', 'keepme', $row['new_col'] ?? '');
check('COR-07: old key absent', !array_key_exists('old_col', $row ?? []));
$wpdb->query('ALTER TABLE ut_ddl DROP COLUMN drop_col');
$row = $wpdb->get_row('SELECT * FROM ut_ddl', ARRAY_A);
check('COR-07: DROP COLUMN removes from data', !array_key_exists('drop_col', $row ?? []));
$cols = $wpdb->get_results('SHOW COLUMNS FROM ut_ddl', ARRAY_A);
check_eq('SHOW COLUMNS after ALTER', 2, count($cols));

// -- SHOW TABLES LIKE (COR-05) ---------------------------------------------------------------------------------
$tables = $wpdb->get_col("SHOW TABLES LIKE 'ut\\_%'");
check('COR-05: SHOW TABLES LIKE finds ut_ tables', count($tables) >= 3, implode(',', $tables));
$tables = $wpdb->get_col('SHOW TABLES');
check('SHOW TABLES (no LIKE) lists tables', count($tables) >= 3);

// -- DESCRIBE ----------------------------------------------------------------------------------------------------
$desc = $wpdb->get_results('DESCRIBE ut_w', ARRAY_A);
$keys = [];
foreach ($desc as $d) { $keys[$d['Field']] = $d['Key']; }
check_eq('DESCRIBE marks PRI', 'PRI', $keys['id'] ?? '');
check_eq('DESCRIBE auto_increment', 'auto_increment', $desc[0]['Extra'] ?? '');

// -- TRUNCATE (COR-06) ---------------------------------------------------------------------------------------------
$wpdb->query('TRUNCATE TABLE ut_ddl');
$wpdb->query('INSERT INTO ut_ddl (new_col) VALUES (\'after-trunc\')');
$row = $wpdb->get_row('SELECT * FROM ut_ddl', ARRAY_A);
check_eq('COR-06: id restarts at 1 after TRUNCATE', '1', (string) ($row['id'] ?? ''));

// -- DROP TABLE ---------------------------------------------------------------------------------------------------
$wpdb->query('DROP TABLE IF EXISTS ut_ddl');
$tables = $wpdb->get_col('SHOW TABLES');
check('DROP TABLE removes from SHOW', !in_array('ut_ddl', $tables, true));

// -- negative: malformed SQL fails loud ----------------------------------------------------------------------------
$r = $wpdb->query('UPDATE ut_w SET score = 1 WHERE');   // empty WHERE tail
check('malformed UPDATE returns false', $r === false, var_export($r, true));
$r = $wpdb->query('DELETE FROM ut_w WHERE name LIKE');  // dangling operator
check('malformed DELETE returns false', $r === false);
$r = $wpdb->query('INSERT INTO ut_w VALUES (nope');
check('malformed INSERT returns false', $r === false);

// -- unsupported verbs and transactions fail loud -------------------------------------------------------------------
check('SET session statement remains compatible', $wpdb->query('SET autocommit = 1') === true);
check('unknown verb fails loud', $wpdb->query('WITH x AS (SELECT 1) SELECT * FROM x') === false);
check('transaction start fails loud', $wpdb->query('START TRANSACTION') === false);
check('transaction commit fails loud', $wpdb->query('COMMIT') === false);

// cleanup ---------------------------------------------------------------------------
$wpdb->query('DROP TABLE IF EXISTS ut_w');
$wpdb->query('DROP TABLE IF EXISTS ut_opts');