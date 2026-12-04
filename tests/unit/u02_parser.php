<?php
/**
 * u02 - Parser namespace helpers: maskLiterals, stripTablePrefixes,
 * splitAndRespectingBetween, parseInValues, likeToRegex.
 */

declare(strict_types=1);

use function HtmlDatabase\Parser\maskLiterals;
use function HtmlDatabase\Parser\stripTablePrefixes;
use function HtmlDatabase\Parser\splitAndRespectingBetween;
use function HtmlDatabase\Parser\parseInValues;
use function HtmlDatabase\Parser\likeToRegex;

suite('u02_parser');

// -- maskLiterals ------------------------------------------------------------------
$m = maskLiterals("SELECT * FROM t WHERE a = 'foo LIMIT bar' AND b = 'x'");
check('mask: length preserved', strlen($m) === strlen("SELECT * FROM t WHERE a = 'foo LIMIT bar' AND b = 'x'"));
check('mask: LIMIT inside literal hidden', strpos($m, 'LIMIT') === false, $m);
check('mask: real structure kept', str_contains($m, "WHERE a = 'xxx") && str_contains($m, "AND b = 'x'"), $m);

$m2 = maskLiterals("a = 'it\\'s ok' , b = \"doubled ''q\"");
check('mask: escaped quote inside literal', substr_count($m2, 'x') >= 5, $m2);

// offsets stay valid
$orig = "WHERE x = 'aa bb' AND y = 1";
$masked = maskLiterals($orig);
check('mask: same length for offset slicing', strlen($orig) === strlen($masked));
check('mask: literal content replaced, quotes kept', $masked === "WHERE x = 'xxxxx' AND y = 1", $masked);

// -- stripTablePrefixes ----------------------------------------------------------------
check('strip: qualified column', stripTablePrefixes('wp_posts.ID = 5') === 'ID = 5');
check('strip: star', stripTablePrefixes('SELECT t.* FROM t') === 'SELECT * FROM t');
check('strip: dotted literal protected',
    stripTablePrefixes("option_name = 'core_updater.lock'") === "option_name = 'core_updater.lock'",
    stripTablePrefixes("option_name = 'core_updater.lock'"));
check('strip: mixed',
    stripTablePrefixes("a.x = 'b.c' AND d.y = 2") === "x = 'b.c' AND y = 2",
    stripTablePrefixes("a.x = 'b.c' AND d.y = 2"));

// -- splitAndRespectingBetween -----------------------------------------------------------
$parts = splitAndRespectingBetween("a = 1 AND b BETWEEN 2 AND 3 AND c = 4");
check('split: BETWEEN kept intact', count($parts) === 3
    && preg_replace('/\s+/', ' ', $parts[1]) === 'b BETWEEN 2 AND 3',
    var_export($parts, true));
$parts = splitAndRespectingBetween("(a = 1 OR b = 2) AND c = 3");
check('split: paren group kept', count($parts) === 2, var_export($parts, true));
$parts = splitAndRespectingBetween("a = 'AND not keyword' AND b = 2");
check('split: AND inside literal ignored', count($parts) === 2, var_export($parts, true));

// -- parseInValues ----------------------------------------------------------------------------
check('in: strings', parseInValues("'a','b','c'") === ['a', 'b', 'c']);
check('in: numbers', parseInValues('1, 2,3') === ['1', '2', '3']);
check('in: comma inside string', parseInValues("'a,b', c") === ['a,b', 'c']);
check('in: escaped quote', parseInValues("'it\\'s', x") === ["it's", 'x'], var_export(parseInValues("'it\\'s', x"), true));
check('in: doubled quote', parseInValues("'it''s'") === ["it's"], var_export(parseInValues("'it''s'"), true));

// -- likeToRegex ----------------------------------------------------------------------------------
check('like: percent', likeToRegex('abc%') === 'abc.*');
check('like: underscore', likeToRegex('a_c') === 'a.c');
check('like: escaped percent', likeToRegex('100\\%') === '100%');
check('like: regex metachars quoted', likeToRegex('a.b') === 'a\\.b');
check('like: match works', preg_match('/^' . likeToRegex('%needle%') . '$/is', 'xx needlexx') === 1);

// -- COR-02 regression: keyword inside literal must not cut WHERE -------------------------------
// Verified end-to-end in u04; here the primitive that makes it possible.
$sql = "SELECT * FROM t WHERE post_content LIKE 'foo LIMIT bar' AND status = 'publish' ORDER BY id LIMIT 5";
$masked = maskLiterals($sql);
// the only remaining LIMIT occurrence must be the real clause
check('COR-02 primitive: single LIMIT after masking',
    preg_match_all('/\bLIMIT\b/', $masked) === 1, substr_count($masked, 'LIMIT') . ' LIMITs left');