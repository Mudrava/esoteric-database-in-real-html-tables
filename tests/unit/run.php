<?php
/**
 * HtmlDB unit test runner. No WordPress, no Docker, no network:
 *
 *   php tests/unit/run.php          # all suites
 *   php tests/unit/run.php u02      # suites matching "u02"
 *
 * Exit code is non-zero when any check fails.
 */

declare(strict_types=1);

error_reporting(E_ALL);
ini_set('display_errors', 'stderr');

require __DIR__ . '/bootstrap.php';

$GLOBALS['T_PASS'] = 0;
$GLOBALS['T_FAIL'] = 0;
$GLOBALS['T_SUITE'] = '';

function suite(string $name): void
{
    $GLOBALS['T_SUITE'] = $name;
    echo "== $name ==\n";
}

function check(string $name, $cond, string $detail = ''): void
{
    if ($cond) {
        $GLOBALS['T_PASS']++;
        echo "PASS  $name\n";
    } else {
        $GLOBALS['T_FAIL']++;
        echo "FAIL  [$GLOBALS[T_SUITE]] $name" . ($detail !== '' ? "  -- $detail" : '') . "\n";
    }
}

function check_eq(string $name, $expected, $actual): void
{
    check($name, $expected === $actual,
        'expected: ' . var_export($expected, true) . ', actual: ' . var_export($actual, true));
}

$suites = glob(__DIR__ . '/u0*.php') ?: [];
sort($suites);
$pattern = $argv[1] ?? '';

foreach ($suites as $suiteFile) {
    $base = basename($suiteFile, '.php');
    if ($pattern !== '' && !str_contains($base, $pattern)) {
        continue;
    }
    require $suiteFile;
}

echo "\n== TOTAL: {$GLOBALS['T_PASS']} passed, {$GLOBALS['T_FAIL']} failed ==\n";
exit($GLOBALS['T_FAIL'] > 0 ? 1 : 0);