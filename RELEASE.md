# HtmlDB 4.0.0

Experimental WordPress database drop-in release. Not production ready.

## Highlights

1. Single file `db.php` remains the distributable implementation.
2. SQL parsing now fails loud for unsupported statements instead of returning guessed results.
3. Composite primary keys, unique conflicts, upsert accounting, literal projections, date projections, REGEXP and SQL NULL are covered.
4. WAL replay, compaction recovery, metadata counters and cross-process table locks are hardened.
5. HTML viewer navigation and Apache browse mode protections are updated.
6. Incremental metadata updates improve write throughput.

## Verification

- Unit tests: 294 passed, 0 failed.
- Docker integration with WordPress, MariaDB, ACF and Elementor: 132 passed, 0 failed.
- Clean installation with deleted volumes completed successfully.
- Real browser checks through Playwright MCP covered viewer pages and HTTP 403 protections.
- Docker benchmark: approximately 3740 inserts per second for 2000 rows.

## Breaking behavior

1. Unsupported SQL statements return an error instead of silent success.
2. Transaction control statements return an error because rollback is not implemented.
3. Ordinary duplicate inserts are rejected instead of overwriting rows.
4. SQL NULL is distinct from an empty string.

Audit reports are intentionally excluded from the release and Git history.
