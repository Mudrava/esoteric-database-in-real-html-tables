<?php
/**
 * u05 - Regression grid: one named check per FIXED audit finding, so a
 * future refactor that reintroduces a bug points straight at the audit ID.
 * (Findings live in the audit folder; IDs are stable.)
 */

declare(strict_types=1);

suite('u05_regressions');

$wpdb = $GLOBALS['wpdb'];

$wpdb->query('DROP TABLE IF EXISTS ut_reg');
$wpdb->query('CREATE TABLE ut_reg (id bigint AUTO_INCREMENT PRIMARY KEY, txt varchar(200), n int DEFAULT 0)');

// COR-01: unsupported mutation WHERE must fail loud, never partially apply
$wpdb->query("INSERT INTO ut_reg (txt) VALUES ('reg-a'), ('reg-b')");
$wpdb->query("INSERT INTO ut_reg (txt) VALUES ('reg-c')");
$res = $wpdb->query("DELETE FROM ut_reg WHERE txt = 'reg-a' OR txt = 'reg-b'");
check('COR-01 OR-delete -> false', $res === false);
check_eq('COR-01 rows intact', 3, (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_reg'));

// COR-02: keyword inside literal
$wpdb->query("INSERT INTO ut_reg (txt) VALUES ('has LIMIT inside')");
$res = $wpdb->get_results("SELECT id FROM ut_reg WHERE txt = 'has LIMIT inside' AND n = 0", ARRAY_A);
check_eq('COR-02 literal LIMIT', 1, count($res));
$wpdb->query("DELETE FROM ut_reg WHERE txt = 'has LIMIT inside'");

// COR-03: batch counters (storage-level, verified in u03; here: affected rows honest)
$res = $wpdb->query("INSERT INTO ut_reg (txt, n) VALUES ('b1', 1), ('b2', 2)");
check_eq('COR-03 multi-row affected', 2, (int) $res);

// COR-05: SHOW TABLES LIKE
$t = $wpdb->get_col("SHOW TABLES LIKE 'ut\\_%'");
check('COR-05 SHOW TABLES LIKE', count($t) >= 1);

// COR-06: TRUNCATE resets auto increment
$wpdb->query('TRUNCATE TABLE ut_reg');
$wpdb->query("INSERT INTO ut_reg (txt) VALUES ('after')");
check_eq('COR-06 truncate seq', '1', (string) $wpdb->get_var("SELECT id FROM ut_reg WHERE txt = 'after'"));

// COR-07: CHANGE COLUMN migrates data
$wpdb->query('ALTER TABLE ut_reg CHANGE txt txt2 varchar(200)');
check_eq('COR-07 change col', 'after', (string) $wpdb->get_var('SELECT txt2 FROM ut_reg'));
$wpdb->query('ALTER TABLE ut_reg DROP COLUMN n');
$row = $wpdb->get_row('SELECT * FROM ut_reg', ARRAY_A);
check('COR-07 drop col', !array_key_exists('n', $row ?? []));

// COR-11: empty explicit PK
$wpdb->query("INSERT INTO ut_reg (id, txt2) VALUES ('', 'emptypk')");
check('COR-11 empty PK auto', (int) $wpdb->get_var("SELECT id FROM ut_reg WHERE txt2 = 'emptypk'") > 0);

// COR-13: WHERE boundary vs literal in SET
$wpdb->query("UPDATE ut_reg SET txt2 = 'a WHERE b' WHERE txt2 = 'emptypk'");
check_eq('COR-13 SET literal WHERE', 'a WHERE b',
    (string) $wpdb->get_var("SELECT txt2 FROM ut_reg WHERE txt2 = 'a WHERE b'"));

// COR-14: UNION inside literal
$res = $wpdb->get_col("SELECT txt2 FROM ut_reg WHERE txt2 LIKE '%UNION%'");
check_eq('COR-14 UNION literal', 0, count($res));

// COR-20: SELECT literal column naming
$row = $wpdb->get_row('SELECT 1', ARRAY_A);
check('COR-20 literal select', array_key_exists('1', $row ?? []));

// COR-23: quoted contradiction
check_eq('COR-23 quoted contradiction', 0,
    (int) $wpdb->get_var("SELECT COUNT(*) FROM ut_reg WHERE 'a'='b'"));

// COR-28: comment before verb
$res = $wpdb->get_results('-- lead comment
SELECT id FROM ut_reg', ARRAY_A);
check_eq('COR-28 lead line comment', 2, count($res));

// CONC-01: sequence writes leave no temp files and stay unique (storage-level in u03)
$seqDir = HTMLDB_BASE_PATH . '/ut_reg';
check_eq('CONC-01 no seq temp files', 0, count(glob($seqDir . '/.seq.tmp.*') ?: []));

// PERF-01: one mutation bumps meta once (total_rows and wal_entries stay in sync)
$meta = json_decode((string) file_get_contents(HTMLDB_BASE_PATH . '/ut_reg/_meta.json'), true);
check('PERF-01 meta has both counters', isset($meta['total_rows'], $meta['wal_entries']));

// SEC-01: redaction helper hides password hashes
$ref = new ReflectionMethod($wpdb, 'redactSecrets');
$red = $ref->invoke($wpdb, "INSERT INTO users (user_pass) VALUES ('\$P\$Babc123XYZ/hash')");
check('SEC-01 hash redacted', !str_contains($red, 'P$Babc'), $red);

// cleanup
$wpdb->query('DROP TABLE IF EXISTS ut_reg');