<?php
/**
 * u01 - InsertTokenizer: the statement-level state machine.
 */

declare(strict_types=1);

use HtmlDatabase\Parser\InsertTokenizer;

suite('u01_tokenizer');

$tk = new InsertTokenizer();

// -- 1. Simple single-row ----------------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a, b) VALUES ('x', 'y')");
check('simple: table', $p !== null && $p['table'] === 't');
check('simple: columns', $p['columns'] === ['a', 'b']);
check('simple: one row', count($p['rows']) === 1 && $p['rows'][0] === ['x', 'y']);

// -- 2. Multi-row ---------------------------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a,b) VALUES (1,2),(3,4),(5,6)");
check('multi-row: 3 rows', $p !== null && count($p['rows']) === 3);
check('multi-row: values', $p['rows'][2] === ['5', '6'], var_export($p['rows'][2] ?? null, true));

// -- 3. Nested parens / serialized data ------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a,b) VALUES ('a(' , 'serialize:array:2:{i:0;i:1;i:0,i:1;i:2;}')");
check('nested: 2 cols parsed', $p !== null && count($p['rows'][0]) === 2, var_export($p['rows'][0] ?? null, true));
check('nested: paren inside literal', $p['rows'][0][0] === 'a(');

// -- 4. Commas inside literals ----------------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a) VALUES ('one, two, three')");
check('comma in literal: single value', $p !== null && $p['rows'][0] === ['one, two, three'],
    var_export($p['rows'][0] ?? null, true));

// -- 5. Backslash escapes ----------------------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a) VALUES ('it\\'s')");
check("backslash quote: value", $p !== null && $p['rows'][0][0] === "it's", var_export($p['rows'][0][0] ?? null, true));

// -- 6. Doubled single quotes --------------------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a) VALUES ('it''s')");
check('doubled quote: value', $p !== null && $p['rows'][0][0] === "it's", var_export($p['rows'][0][0] ?? null, true));

// -- 7. NULL / NOW() / UNIX_TIMESTAMP() --------------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a,b,c,d) VALUES (NULL, NOW(), UNIX_TIMESTAMP(), 'x')");
check('NULL becomes empty string', $p['rows'][0][0] === '');
check('NOW() evaluated', preg_match('/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/', $p['rows'][0][1]) === 1, $p['rows'][0][1]);
check('UNIX_TIMESTAMP() evaluated', ctype_digit($p['rows'][0][2]), $p['rows'][0][2]);
check('plain value kept', $p['rows'][0][3] === 'x');

// -- 8. ON DUPLICATE KEY UPDATE ------------------------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a,b) VALUES ('1','2') ON DUPLICATE KEY UPDATE b = VALUES(b), a = a + 5");
check('onDup detected', $p !== null && $p['onDuplicate'] !== null);
check_eq('onDup: VALUES(col)', 'VALUES(b)', $p['onDuplicate']['b'] ?? null);
check_eq('onDup: col + N', 'a + 5', $p['onDuplicate']['a'] ?? null);

// ON DUPLICATE with a literal containing the keyword inside a string value
$p = $tk->tokenize("INSERT INTO t (a) VALUES ('on duplicate key update inside string') ");
check('literal with keyword: no onDup', $p !== null && $p['onDuplicate'] === null,
    var_export($p['onDuplicate'] ?? 'null', true));

// -- 9. Modifiers ---------------------------------------------------------------------------
$p = $tk->tokenize("INSERT IGNORE INTO t (a) VALUES ('1')");
check('IGNORE flag', $p !== null && $p['ignore'] === true);
$p = $tk->tokenize("INSERT LOW_PRIORITY INTO t (a) VALUES ('1')");
check('LOW_PRIORITY: no ignore', $p !== null && $p['ignore'] === false);
$p = $tk->tokenize("INSERT HIGH_PRIORITY DELAYED IGNORE INTO t (a) VALUES ('1')");
check('combined modifiers with IGNORE', $p !== null && $p['ignore'] === true);

// -- 10. Backtick-quoted table ---------------------------------------------------------------
$p = $tk->tokenize("INSERT INTO `tbl` (`a`, `b`) VALUES ('1','2')");
check('backticks stripped from table', $p !== null && $p['table'] === 'tbl');
check('backticks stripped from columns', $p['columns'] === ['a', 'b']);

// -- 11. Trailing semicolon --------------------------------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a) VALUES ('1');");
check('trailing semicolon', $p !== null && $p['rows'][0] === ['1']);

// -- 12. Malformed -----------------------------------------------------------------------------
check('garbage returns null', $tk->tokenize('NOT SQL AT ALL') === null);
check('unclosed paren returns null', $tk->tokenize("INSERT INTO t (a VALUES ('1')") === null);
check('missing VALUES returns null', $tk->tokenize("INSERT INTO t (a) SET a = 1") === null);

// -- 13. Escaped backslash before quote (\\ then ') ------------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a) VALUES ('path\\\\','x')");
check('escaped backslash kept, second col parsed', $p !== null && count($p['rows'][0]) === 2
    && $p['rows'][0][0] === 'path\\', var_export($p['rows'][0] ?? null, true));

// -- 14. String containing a closing-paren lookalike -------------------------------------------------
$p = $tk->tokenize("INSERT INTO t (a,b) VALUES (')', '(')");
check('paren chars inside literals', $p !== null && $p['rows'][0] === [')', '('],
    var_export($p['rows'][0] ?? null, true));