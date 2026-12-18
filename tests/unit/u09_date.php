<?php
/**
 * u10 - Date function projection semantics.
 */

declare(strict_types=1);

suite('u09_date');

$wpdb = $GLOBALS['wpdb'];
$wpdb->query('DROP TABLE IF EXISTS ut_date');
$wpdb->query('CREATE TABLE ut_date (id bigint AUTO_INCREMENT PRIMARY KEY, post_date varchar(50))');
$wpdb->query("INSERT INTO ut_date (post_date) VALUES ('2025-03-15 10:20:30'), ('2025-03-16 11:21:31'), ('2024-01-01 01:02:03')");

$rows = $wpdb->get_results('SELECT DISTINCT YEAR(post_date) AS y, MONTH(post_date) AS m FROM ut_date ORDER BY y, m', ARRAY_A);
check_eq('date projections are distinct', 2, count($rows));
check_eq('date projections honor ORDER BY', '2024', (string) ($rows[0]['y'] ?? ''));
$rows = $wpdb->get_results('SELECT HOUR(post_date) AS h FROM ut_date ORDER BY h LIMIT 1', ARRAY_A);
check_eq('hour projection is supported', '1', (string) ($rows[0]['h'] ?? ''));
$rows = $wpdb->get_results('SELECT YEAR(post_date) AS y FROM ut_date ORDER BY y DESC LIMIT 1', ARRAY_A);
check_eq('date projection honors LIMIT and ORDER BY', '2025', (string) ($rows[0]['y'] ?? ''));

$wpdb->query('DROP TABLE IF EXISTS ut_date');
