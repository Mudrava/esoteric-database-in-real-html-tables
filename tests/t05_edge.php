<?php
/**
 * T05 - edge regressions for bugs found in the December 2026 audit.
 * Runs inside the Docker bench against real WordPress.
 * Each check names the audit finding it guards (COR-xx).
 * Run: wp eval-file htmldb-tests/t05_edge.php --allow-root
 */
global $wpdb, $PASS, $FAIL;
$PASS = 0; $FAIL = 0;
function check(string $name, $cond, $detail = ''): void {
    global $PASS, $FAIL;
    if ($cond) { $PASS++; echo "PASS  $name\n"; }
    else { $FAIL++; echo "FAIL  $name  $detail\n"; }
}

// Fixture table with a keyword-laden lifecycle.
$wpdb->query('DROP TABLE IF EXISTS wp_t05_edge');
$wpdb->query('CREATE TABLE wp_t05_edge (
    id bigint unsigned NOT NULL AUTO_INCREMENT,
    name varchar(191) NOT NULL,
    status varchar(20) NOT NULL DEFAULT \'draft\',
    score int NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE KEY name_u (name)
)');
$wpdb->query("INSERT INTO wp_t05_edge (name, status, score) VALUES ('edge-a', 'live', 10)");
$wpdb->query("INSERT INTO wp_t05_edge (name) VALUES ('edge-b')");
$wpdb->query("INSERT INTO wp_t05_edge (name, status, score) VALUES ('edge-c', 'live', 30)");

// -- COR-01: LIKE in DELETE WHERE really deletes --------------------------------------
// (the pre-audit parser silently turned this into a no-op)
$del = $wpdb->query("INSERT INTO wp_t05_edge (name, status) VALUES ('edge-tmp1', 'live')");
$del = $wpdb->query("DELETE FROM {$wpdb->prefix}t05_edge WHERE name LIKE 'edge-tmp%'");
check('COR-01: LIKE DELETE affects the tmp row', (int)$del === 1, "affected: " . var_export($del, true));
$left = (int)$wpdb->get_var("SELECT COUNT(*) FROM {$wpdb->prefix}t05_edge WHERE name LIKE 'edge-tmp%'");
check('COR-01: LIKE DELETE removed the row', $left === 0, "left: $left");

// -- COR-01: OR in mutation WHERE fails loud and destroys nothing -----------------------
$res = $wpdb->query("DELETE FROM {$wpdb->prefix}t05_edge WHERE name = 'edge-a' OR name = 'edge-c'");
check('COR-01: OR DELETE returns false', $res === false, var_export($res, true));
$cnt = (int)$wpdb->get_var("SELECT COUNT(*) FROM {$wpdb->prefix}t05_edge WHERE name IN ('edge-a','edge-c')");
check('COR-01: OR DELETE destroyed nothing', $cnt === 2, "rows: $cnt");

// -- COR-01: LIKE purge pattern used by core transient cleanup ----------------------------
$wpdb->query("INSERT INTO {$wpdb->options} (option_name, option_value, autoload) VALUES ('_transient_t05_x', 'v', 'off')");
$wpdb->query("INSERT INTO {$wpdb->options} (option_name, option_value, autoload) VALUES ('_transient_t05_y', 'v', 'off')");
$del = $wpdb->query("DELETE FROM {$wpdb->options} WHERE option_name LIKE '\\_transient\\_t05\\_%'");
check('COR-01: escaped-underscore LIKE DELETE works', (int)$del === 2, "affected: " . var_export($del, true));

// -- COR-02: WHERE with keyword inside a literal ------------------------------------------
$wpdb->query("INSERT INTO {$wpdb->prefix}t05_edge (name, status, score) VALUES ('tutorial ORDER BY x LIMIT 1', 'live', 5)");
$r = $wpdb->get_results("SELECT id FROM {$wpdb->prefix}t05_edge WHERE name = 'tutorial ORDER BY x LIMIT 1' AND status = 'live'", ARRAY_A);
check('COR-02: literal with ORDER BY/LIMIT keeps WHERE intact', count($r) === 1, 'rows: ' . count($r));
$wpdb->query("DELETE FROM {$wpdb->prefix}t05_edge WHERE name = 'tutorial ORDER BY x LIMIT 1'");

// -- COR-05: SHOW TABLES LIKE ---------------------------------------------------------------
$tables = $wpdb->get_col('SHOW TABLES LIKE \'wp\\_%\'');
check('COR-05: SHOW TABLES LIKE wp\\_% finds core tables', count($tables) > 5, 'found: ' . count($tables));
$tables = $wpdb->get_col('SHOW TABLES LIKE \'wp_t05\\_%\'');
check('COR-05: SHOW TABLES LIKE narrow pattern', in_array('wp_t05_edge', $tables, true), implode(',', $tables));

// -- COR-06: TRUNCATE resets AUTO_INCREMENT ---------------------------------------------------
$wpdb->query('TRUNCATE TABLE wp_t05_edge');
$wpdb->query("INSERT INTO wp_t05_edge (name) VALUES ('after-trunc')");
$row = $wpdb->get_row("SELECT * FROM wp_t05_edge WHERE name = 'after-trunc'", ARRAY_A);
check('COR-06: id restarts at 1 after TRUNCATE', ($row['id'] ?? '') == 1, 'id: ' . var_export($row['id'] ?? null, true));

// -- COR-07: CHANGE COLUMN carries data --------------------------------------------------------
$wpdb->query('ALTER TABLE wp_t05_edge CHANGE name title varchar(191) NOT NULL');
$row = $wpdb->get_row('SELECT * FROM wp_t05_edge', ARRAY_A);
check('COR-07: CHANGE COLUMN renamed data', array_key_exists('title', $row ?? []) && ($row['title'] ?? '') === 'after-trunc',
    var_export(array_keys($row ?? []), true));
$wpdb->query('ALTER TABLE wp_t05_edge DROP COLUMN score');
$row = $wpdb->get_row('SELECT * FROM wp_t05_edge', ARRAY_A);
check('COR-07: DROP COLUMN removed data', !array_key_exists('score', $row ?? []));
// queries on the renamed column work end-to-end
$wpdb->query("INSERT INTO wp_t05_edge (title, status) VALUES ('after-drop', 'live')");
$n = (int)$wpdb->get_var("SELECT COUNT(*) FROM wp_t05_edge WHERE title = 'after-drop'");
check('COR-07: renamed column queryable', $n === 1, "count: $n");

// -- COR-11: empty explicit PK becomes auto ----------------------------------------------------
$wpdb->query("INSERT INTO wp_t05_edge (id, title, status) VALUES ('', 'emptypk', 'live')");
$row = $wpdb->get_row("SELECT * FROM wp_t05_edge WHERE title = 'emptypk'", ARRAY_A);
check('COR-11: empty PK got a generated id', ($row['id'] ?? '') !== '' && (int)$row['id'] > 0,
    var_export($row['id'] ?? null, true));

// -- ON DUPLICATE KEY UPDATE through unique key (post-audit fix) --------------------------------
$wpdb->query("INSERT INTO wp_t05_edge (title, status) VALUES ('odk-row', 'live')");
$wpdb->query("INSERT INTO wp_t05_edge (title, status) VALUES ('odk-row', 'x') ON DUPLICATE KEY UPDATE status = 'updated'");
check('ON DUP via unique key updated', $wpdb->get_var("SELECT status FROM wp_t05_edge WHERE title = 'odk-row'") === 'updated',
    var_export($wpdb->get_var("SELECT status FROM wp_t05_edge WHERE title = 'odk-row'"), true));
$n = (int)$wpdb->get_var("SELECT COUNT(*) FROM wp_t05_edge WHERE title = 'odk-row'");
check('ON DUP via unique key kept one row', $n === 1, "rows: $n");

// -- INSERT IGNORE still enforces the unique key --------------------------------------------------
$a = $wpdb->query("INSERT IGNORE INTO wp_t05_edge (title, status) VALUES ('odk-row', 'z')");
check('INSERT IGNORE duplicate skipped', (int)$a === 0, var_export($a, true));

// -- comments before the verb ----------------------------------------------------------------------
$r = $wpdb->get_results("/* t05 hint */ SELECT id FROM {$wpdb->prefix}t05_edge LIMIT 1", ARRAY_A);
check('COR-28: block comment before SELECT', count($r) === 1, 'rows: ' . count($r));

// -- full WordPress smoke after all the DDL churn ---------------------------------------------------
$pid = wp_insert_post(['post_title' => 'T05 smoke', 'post_status' => 'publish']);
check('WP insert still works after DDL', is_numeric($pid) && $pid > 0, "got: $pid");
update_post_meta($pid, 't05_key', 't05-val');
check('WP meta roundtrip', get_post_meta($pid, 't05_key', true) === 't05-val');
wp_delete_post($pid, true);

$wpdb->query('DROP TABLE IF EXISTS wp_t05_edge');

echo "\n== T05: $PASS passed, $FAIL failed ==\n";