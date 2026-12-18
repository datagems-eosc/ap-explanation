"""
Setting a database up for a data source, for the time of a task.
Some type of Data requires seeding the database with tables and data (e.g. CSV sets), while others (e.g. relational) do not.  
This module provides a context manager that performs the setup and teardown of the database for a given data source.
"""

import asyncio
import csv
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

from psycopg import AsyncConnection
from psycopg.sql import SQL, Identifier, Literal

from ap_explanation.domains.provenance.data_sources import CsvSetDataSource

from .seed import seed_database

logger = logging.getLogger(__name__)

# Longer than the mount's directory cache.
FILE_WAIT_SECONDS = 15


@seed_database.register(CsvSetDataSource)
@asynccontextmanager
async def _seed_csv_set(data_source: CsvSetDataSource, conn: AsyncConnection, src_dir: Path) -> AsyncGenerator[None]:
    """Create a new schema and populate it with tables based on the CSV nodes.
    The schema is dropped when the context exits.
    Args:
        conn: An active database connection
        src_dir: The local directory where CSV files are stored

    Yields:
        None, but the database will be seeded with the CSV data for the duration of the context

    """
    schema = data_source.schema_name
    try:
        await _setup(data_source, conn, Identifier(schema), src_dir)
        yield
    finally:
        await _teardown(conn=conn, schema=Identifier(schema))


async def _setup(data_source: CsvSetDataSource, conn: AsyncConnection, schema: Identifier, src_dir: Path) -> None:
    """Create a new schema and populate it with tables based on the CSV nodes."""

    await conn.execute(SQL("CREATE SCHEMA {}").format(schema))
    logger.info("Created playground schema '%s'", schema)

    for node in data_source.data_nodes:
        table_name = data_source.table_name(node)
        content_url = node.content_url
        assert content_url is not None, "checked by CsvSetDataSource"
        local_path = _resolve_local_path(content_url, src_dir)
        await _wait_for(local_path)
        assert local_path.exists(
        ), f"Local file '{local_path}' does not exist for CSV node '{node.name}'"

        await _create_table_from_path(data_source, conn, schema, local_path, table_name)
        logger.info(
            "Seeded table '%s.%s' from '%s'", schema, table_name, content_url
        )


async def _wait_for(path: Path, seconds: int = FILE_WAIT_SECONDS) -> None:
    """A file written to the bucket a moment ago may not show in the FUSE mount yet:
    the mount lists its folders from a cache (`--dir-cache-time=10s`)."""
    for _ in range(seconds):
        if path.exists():
            return
        await asyncio.sleep(1)


async def _create_table_from_path(data_source: CsvSetDataSource, conn: AsyncConnection, schema: Identifier, local_path: Path, table_name: str) -> None:
    """Create a table in the database by reading the header and contents of the CSV file."""
    delimiter = data_source.base_node.delimiter or ","

    with local_path.open(encoding="utf-8", newline="") as f:
        reader = csv.reader(f, delimiter=delimiter)
        headers = next(reader)

    # Create the table
    col_defs = (
        SQL(", ")
        .join(SQL("{} TEXT").format(Identifier(h.strip())) for h in headers)
    )
    create_table_query = (
        SQL("CREATE TABLE {}.{} ({})")
        .format(schema, Identifier(table_name), col_defs)
    )
    await conn.execute(create_table_query)

    # Fill it with data, the buffer size is limited to avoid eventual memory issues
    with local_path.open("rb") as f:
        cpy_query = (
            SQL("COPY {}.{} FROM STDIN WITH (FORMAT csv, DELIMITER {}, HEADER true)")
            .format(schema, Identifier(table_name), Literal(delimiter))
        )
        async with conn.cursor().copy(cpy_query) as copy:
            while chunk := f.read(2 ** 16):
                await copy.write(chunk)

    await _type_columns(conn, schema, Identifier(table_name), [h.strip() for h in headers])


# A CSV holds text. A column becomes the first of these types that all its values fit:
# `position = 1`, `year > 2010`, `won = TRUE` or SUM(points) fail on text. A number written with a
# leading zero ("007") or a "+" ("+33612345678") is a code and stays text. Empty and \N
# (the NULL of PostgreSQL and MySQL dumps) are NULL in every column.
# shortcut: each file is typed on its own. A join key that is all numbers in one file but
# holds one "N/A" in the other compares bigint with text and fails; the AP would have to
# give the types.
_NULLS = SQL("('', '\\N')")
_TYPES = {
    "bigint": SQL("pg_input_is_valid({c}, 'bigint') AND {c} !~ '^ *([+]|-?0[0-9])'"),
    "numeric": SQL("pg_input_is_valid({c}, 'numeric') AND {c} ~ '[0-9]' AND {c} !~ '^ *([+]|-?0[0-9])'"),
    "date": SQL("{c} ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' AND pg_input_is_valid({c}, 'date')"),
    "timestamptz": SQL("{c} ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}[T ][0-9]' AND pg_input_is_valid({c}, 'timestamptz')"),
    # Only the words: "1", "t" or "yes" may be codes.
    "boolean": SQL("lower(btrim({c})) IN ('true', 'false')"),
}


async def _type_columns(conn: AsyncConnection, schema: Identifier, table: Identifier, headers: list[str]) -> None:
    """Give each column of a loaded CSV table the narrowest type all its values fit,
    in one scan and one rewrite. A column with no value, or a value of no such type,
    stays text."""
    checks = []
    for header in headers:
        # One array per column: PostgreSQL allows 1664 values in a SELECT, a table 1600 columns.
        c = Identifier(header)
        tests = [SQL("bool_and({}) FILTER (WHERE {} NOT IN {})").format(test.format(c=c), c, _NULLS)
                 for test in _TYPES.values()]
        tests.append(SQL("bool_or({} = '\\N')").format(c))
        checks.append(SQL("ARRAY[{}]").format(SQL(", ").join(tests)))
    cursor = await conn.execute(SQL("SELECT {} FROM {}.{}").format(SQL(", ").join(checks), schema, table))
    row = await cursor.fetchone()
    assert row is not None
    changes = []
    for header, fits in zip(headers, row):
        kind = next((name for name, ok in zip(_TYPES, fits) if ok), None)
        c = Identifier(header)
        if kind:
            changes.append(SQL("ALTER COLUMN {} TYPE {} USING NULLIF(NULLIF({}, ''), '\\N')::{}").format(
                c, SQL(kind), c, SQL(kind)))
        elif fits[-1]:
            changes.append(SQL("ALTER COLUMN {} TYPE text USING NULLIF({}, '\\N')").format(c, c))
    if changes:
        await conn.execute(SQL("ALTER TABLE {}.{} {}").format(schema, table, SQL(", ").join(changes)))


async def _teardown(conn: AsyncConnection, schema: Identifier) -> None:
    try:
        query = SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(schema)
        await conn.execute(query)
        logger.debug("Dropped playground schema '%s'", schema)
    except Exception:
        logger.warning(
            "Failed to drop playground schema '%s' — it may need manual cleanup",
            schema,
            exc_info=True,
        )


def _resolve_local_path(content_url: str, base_dir: Path) -> Path:
    """Map 's3:/some/path.csv' to '{mount}/some/path.csv'."""
    sanitized = content_url.removeprefix("s3:/").lstrip("/")
    return base_dir / sanitized
