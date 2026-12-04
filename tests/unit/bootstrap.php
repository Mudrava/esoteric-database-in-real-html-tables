<?php
/**
 * HtmlDB unit-test harness bootstrap.
 *
 * Loads db.php as a library WITHOUT WordPress: defines the minimal
 * contract the drop-in expects (ABSPATH, wpdb base class, apply_filters)
 * and points the storage at an isolated temp directory.
 *
 * Usage: require __DIR__ . '/bootstrap.php'; then use the engine classes
 * or the global $wpdb instance. Run suites via run.php (no Docker needed).
 */

declare(strict_types=1);

// Isolated storage per harness run.
$_htmldbRoot = rtrim(sys_get_temp_dir(), '/') . '/htmldb-unit-' . getmypid();
if (!is_dir($_htmldbRoot)) {
    mkdir($_htmldbRoot, 0755, true);
}

if (!defined('ABSPATH')) {
    define('ABSPATH', $_htmldbRoot . '/wp/');
}
if (!defined('WPINC')) {
    define('WPINC', 'wp-includes');
}
if (!defined('WP_CONTENT_DIR')) {
    define('WP_CONTENT_DIR', $_htmldbRoot . '/wp-content');
}
if (!defined('HTMLDB_BASE_PATH')) {
    define('HTMLDB_BASE_PATH', $_htmldbRoot . '/html_db');
}

/**
 * Minimal wpdb stand-in. Only the surface HtmlDatabase_WPDB touches:
 * properties, show_errors(), flush(), set_prefix(), prepare() and the
 * remove_placeholder_escape() hash contract.
 */
if (!class_exists('wpdb')) {
    class wpdb
    {
        public string $prefix = '';
        public string $base_prefix = '';
        public string $error = '';
        public string $last_error = '';
        public string $last_query = '';
        public int $num_queries = 0;
        public int $num_rows = 0;
        public int $rows_affected = 0;
        public int $insert_id = 0;
        /** @var array<int, object>|null */
        public ?array $last_result = null;
        public bool $ready = false;
        public bool $show_errors_flag = false;
        public string $charset = '';
        public string $collate = '';
        public bool $is_mysql = false;
        public bool $has_connected = false;
        public mixed $dbuser = '';
        public mixed $dbpassword = '';
        public mixed $dbname = '';
        public mixed $dbhost = '';

        // Table properties set by set_prefix()
        public string $posts = '';
        public string $postmeta = '';
        public string $options = '';
        public string $users = '';
        public string $usermeta = '';
        public string $comments = '';
        public string $commentmeta = '';
        public string $terms = '';
        public string $termmeta = '';
        public string $term_taxonomy = '';
        public string $term_relationships = '';
        public string $links = '';
        public string $term_split_shared = '';

        public function show_errors($mode = true) { $this->show_errors_flag = (bool) $mode; }
        public function hide_errors() { $this->show_errors_flag = false; }
        public function register_error($str) { $this->last_error = (string) $str; }

        public function flush(): void
        {
            $this->last_result = null;
            $this->num_rows = 0;
            $this->last_error = '';
        }

        public function set_prefix($prefix): void
        {
            $this->prefix = $this->process_prefix($prefix);
            $this->base_prefix = $this->prefix;
            foreach (['posts','postmeta','options','users','usermeta','comments',
                      'commentmeta','terms','termmeta','term_taxonomy',
                      'term_relationships','links'] as $t) {
                $this->{$t} = $this->prefix . $t;
            }
        }

        protected function process_prefix($prefix): string
        {
            $prefix = (string) $prefix;
            $prefix = str_replace(['\\', '"', "'", '`', '[', ']'], '', $prefix);
            return $prefix;
        }

        public function remove_placeholder_escape($sql)
        {
            if (!is_string($sql)) return $sql;
            return str_replace("&#37;", "%", $sql);
        }

        /** Minimal prepare(): %d int, %f float, %s escaped+quoted. */
        public function prepare(string $query, ...$args): string|Stringable
        {
            if (count($args) === 1 && is_array($args[0])) {
                $args = $args[0];
            }
            $i = 0;
            return preg_replace_callback(
                '/%d|%f|%s/',
                function ($m) use (&$i, $args) {
                    $v = $args[$i++] ?? '';
                    return match ($m[0]) {
                        '%d' => (string)(int) $v,
                        '%f' => (string)(float) $v,
                        '%s' => "'" . addslashes((string) $v) . "'",
                    };
                },
                $query
            ) ?? $query;
        }

        public function get_var(?string $query = null)
        {
            $this->query($query);
            $row = $this->last_result[0] ?? null;
            if ($row === null) return null;
            $values = (array) $row;
            return reset($values);
        }

        public function get_col(?string $query = null): array
        {
            $this->query($query);
            $out = [];
            foreach ($this->last_result ?? [] as $row) {
                $values = (array) $row;
                $out[] = reset($values);
            }
            return $out;
        }

        public function get_row(?string $query = null, $output = null)
        {
            $this->query($query);
            $row = $this->last_result[0] ?? null;
            if ($row === null) return null;
            if ($output === ARRAY_A) return (array) $row;
            return $row;
        }

        public function get_results(?string $query = null, $output = null): array
        {
            $this->query($query);
            $rows = $this->last_result ?? [];
            if ($output === ARRAY_A) return array_map(static fn($r) => (array) $r, $rows);
            return $rows;
        }

        public function update(string $table, array $data, array $where, ?array $fmt = null, ?array $where_fmt = null): int|false
        {
            $sets = [];
            foreach ($data as $k => $v) {
                $sets[] = "`$k` = '" . addslashes((string) $v) . "'";
            }
            $wheres = [];
            foreach ($where as $k => $v) {
                $wheres[] = "`$k` = '" . addslashes((string) $v) . "'";
            }
            return $this->query("UPDATE $table SET " . implode(', ', $sets) . ' WHERE ' . implode(' AND ', $wheres));
        }

        public function insert(string $table, array $data, ?array $fmt = null): int|false
        {
            $cols = array_keys($data);
            $vals = array_map(static fn($v) => "'" . addslashes((string) $v) . "'", array_values($data));
            return $this->query(
                "INSERT INTO $table (`" . implode('`, `', $cols) . "`) VALUES (" . implode(', ', $vals) . ')'
            );
        }

        public function query($query)
        {
            throw new \RuntimeException('wpdb stub: query() must be overridden by HtmlDatabase_WPDB');
        }
    }
}

if (!class_exists('WP_Error')) {
    // Not needed by the engine; kept out on purpose.
}

if (!function_exists('apply_filters')) {
    function apply_filters(string $hook, $value, ...$args)
    {
        return $value;
    }
}

if (!defined('ARRAY_A')) {
    define('ARRAY_A', 'ARRAY_A');
}
if (!defined('OBJECT')) {
    define('OBJECT', 'OBJECT');
}

$GLOBALS['table_prefix'] = 'wp_';

require_once dirname(__DIR__, 2) . '/db.php';