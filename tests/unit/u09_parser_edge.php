<?php
/**
 * u09 - Parser edge cases and SQL result semantics.
 */

declare(strict_types=1);

suite('u09_parser_edge');

$wpdb = $GLOBALS['wpdb'];
$wpdb->query('DROP TABLE IF EXISTS ut_parser_edge');
$wpdb->query('CREATE TABLE ut_parser_edge (id bigint AUTO_INCREMENT PRIMARY KEY, txt varchar(200), n int)');
$wpdb->query("INSERT INTO ut_parser_edge (txt, n) VALUES ('a''b.c', 1), ('é', 2), ('a', 3)");

$row = $wpdb->get_row("SELECT * FROM ut_parser_edge WHERE txt = 'a''b.c'", ARRAY_A);
check_eq('doubled quote and dotted literal round trip', "a'b.c", $row['txt'] ?? '');
check_eq('Unicode underscore matches one character', 2,
    (int) $wpdb->get_var("SELECT COUNT(*) FROM ut_parser_edge WHERE txt LIKE '_'"));

$row = $wpdb->get_row('SELECT txt AS label FROM ut_parser_edge WHERE n = 1', ARRAY_A);
check_eq('plain column alias preserves value', "a'b.c", $row['label'] ?? '');
$result = $wpdb->query('SELECT UPPER(txt) FROM ut_parser_edge');
check('unsupported SELECT expression fails loud', $result === false);
$rows = $wpdb->get_results('SELECT COUNT(*) AS c FROM ut_parser_edge LIMIT 0', ARRAY_A);
check_eq('aggregate LIMIT zero returns no rows', 0, count($rows));
$rows = $wpdb->get_results('SELECT 1 AS test FROM ut_parser_edge LIMIT 1', ARRAY_A);
check_eq('literal projection returns one row', 1, count($rows));
check_eq('literal projection returns its value', '1', (string) ($rows[0]['test'] ?? ''));
$rows = $wpdb->get_results('SELECT 1 AS test FROM ut_parser_edge WHERE n = 999', ARRAY_A);
check_eq('literal projection respects WHERE', 0, count($rows));

$wpdb->query('DROP TABLE IF EXISTS ut_parser_regexp');
$wpdb->query('CREATE TABLE ut_parser_regexp (id bigint AUTO_INCREMENT PRIMARY KEY, txt varchar(200))');
$wpdb->query("INSERT INTO ut_parser_regexp (txt) VALUES ('rss_0123456789abcdef0123456789abcdef_ts'), ('other')");
$result = $wpdb->query("DELETE FROM ut_parser_regexp WHERE txt REGEXP '^rss_[0-9a-f]{32}(_ts)?$'");
check_eq('REGEXP mutation deletes matching row', 1, (int) $result);
check_eq('REGEXP mutation leaves other row', 1,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_parser_regexp'));
$result = $wpdb->query("DELETE FROM ut_parser_regexp WHERE txt REGEXP '['");
check('invalid REGEXP fails loud', $result === false);
check_eq('invalid REGEXP does not delete rows', 1,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_parser_regexp'));
$wpdb->query('DROP TABLE IF EXISTS ut_parser_regexp');

$wpdb->query('DROP TABLE IF EXISTS ut_transient');
$wpdb->query('CREATE TABLE ut_transient (option_id bigint AUTO_INCREMENT PRIMARY KEY, option_name varchar(200) UNIQUE, option_value varchar(200))');
$wpdb->query("INSERT INTO ut_transient (option_name, option_value) VALUES ('_transient_old', 'x'), ('_transient_timeout_old', '1'), ('_transient_new', 'x'), ('_transient_timeout_new', '9999')");
$result = $wpdb->query("DELETE a, b FROM ut_transient a, ut_transient b WHERE a.option_name LIKE '\\_transient\\_%' AND a.option_name NOT LIKE '\\_transient\\_timeout\\_%' AND b.option_name = CONCAT( '_transient_timeout_', SUBSTRING( a.option_name, 12 ) ) AND b.option_value < 100");
check_eq('WordPress transient multi-table delete', 1, (int) $result);
check_eq('expired transient timeout removed', 0,
    (int) $wpdb->get_var("SELECT COUNT(*) FROM ut_transient WHERE option_name = '_transient_timeout_old'"));
check_eq('future transient timeout retained', 1,
    (int) $wpdb->get_var("SELECT COUNT(*) FROM ut_transient WHERE option_name = '_transient_timeout_new'"));
$wpdb->query('DROP TABLE IF EXISTS ut_transient');

$result = $wpdb->query("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'wordpress' AND TABLE_NAME IN ('wp_posts') AND ENGINE = 'MyISAM'");
check_eq('information_schema MyISAM probe returns no rows', 0, (int) $result);
check_eq('information_schema probe does not set an error', '', (string) $wpdb->last_error);

try {
    new \HtmlDatabase\Core\Configuration(sys_get_temp_dir() . '/htmldb-invalid', 0, 1);
    check('zero chunk size is rejected', false);
} catch (InvalidArgumentException $e) {
    check('zero chunk size is rejected', true);
}
$ref = new ReflectionMethod($wpdb, 'inferSiteUrl');
$oldHost = $_SERVER['HTTP_HOST'] ?? null;
$_SERVER['HTTP_HOST'] = 'evil.example/<script>';
$inferred = $ref->invoke($wpdb);
check('unsafe HTTP host is not persisted', !str_contains($inferred, '<script>'));

$wpdb->query('DROP TABLE IF EXISTS ut_null');
$wpdb->query('CREATE TABLE ut_null (id bigint AUTO_INCREMENT PRIMARY KEY, txt varchar(200), n int)');
$wpdb->query("INSERT INTO ut_null (txt, n) VALUES (NULL, 0), ('', 1)");
check_eq('SQL NULL is distinct from empty string', 1,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_null WHERE txt IS NULL'));
check_eq('empty string is not null', 1,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_null WHERE txt IS NOT NULL'));
$row = $wpdb->get_row('SELECT txt FROM ut_null WHERE n = 0', ARRAY_A);
check('SQL NULL is returned as PHP null', array_key_exists('txt', $row) && $row['txt'] === null);
$wpdb->query('UPDATE ut_null SET txt = NULL WHERE n = 1');
check_eq('NULL assignment is stored distinctly', 2,
    (int) $wpdb->get_var('SELECT COUNT(*) FROM ut_null WHERE txt IS NULL'));
$wpdb->query('DROP TABLE IF EXISTS ut_null');
if ($oldHost === null) {
    unset($_SERVER['HTTP_HOST']);
} else {
    $_SERVER['HTTP_HOST'] = $oldHost;
}

$wpdb->query('DROP TABLE IF EXISTS ut_parser_edge');
