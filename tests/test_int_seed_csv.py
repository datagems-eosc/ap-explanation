from pathlib import Path

import pytest
from moma_management.domain.generated.nodes.dataset.csvSet_schema import CsvSet
from moma_management.domain.generated.nodes.dataset.data_schema import Data
from psycopg import AsyncConnection
from psycopg.sql import SQL, Identifier

from ap_explanation.domains.provenance.data_sources.csv_set_ds import CsvSetDataSource
from ap_explanation.repositories.seeders import seed_database

FIXTURES_DIR = Path(__file__).parent.parent / "fixtures"
# All CSV files are stored under fixtures/real_mathe/ and referenced via s3:/ URIs
# The _resolve_local_path strips "s3:/" and joins to src_dir, so src_dir must be the
# parent such that src_dir / "real_mathe/assessment.csv" exists.
CSV_SRC_DIR = FIXTURES_DIR


def _make_csv_source(csv_filenames: list[str], delimiter: str = ",") -> CsvSetDataSource:
    """Build a CsvSetDataSource backed by files in fixtures/real_mathe/."""
    return CsvSetDataSource(
        base_node=CsvSet(name="csvs", delimiter=delimiter),
        # By alias: pyright only knows the field's name, and with extra="allow"
        # content_url= would land in model_extra
        data_nodes=[Data.model_validate({"name": name, "contentUrl": f"s3:/csvs/{name}"})
                   for name in csv_filenames],
    )


async def _schema_exists(conn: AsyncConnection, schema_name: str) -> bool:
    async with conn.cursor() as cur:
        await cur.execute(
            SQL("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s"),
            (schema_name,),
        )
        return await cur.fetchone() is not None


@pytest.mark.asyncio
async def test_seed_database_loads_each_csv_for_the_context(db_connection: AsyncConnection):
    """Each CSV file is a table holding its rows, in a schema dropped when the context exits."""
    ds = _make_csv_source(["assessment.csv", "platform__topic.csv"])

    async with seed_database(ds, db_connection, CSV_SRC_DIR):
        for table in ds.table_names:
            cursor = await db_connection.execute(
                SQL("SELECT COUNT(*) FROM {}.{}").format(Identifier(ds.schema_name), Identifier(table))
            )
            row = await cursor.fetchone()
            assert row is not None and row[0] > 0, f"Table '{table}' should hold the rows of its file"

    assert not await _schema_exists(db_connection, ds.schema_name)


@pytest.mark.asyncio
async def test_seed_database_teardown_on_exception(db_connection: AsyncConnection):
    """Schema is cleaned up even when an exception is raised inside the context."""
    ds = _make_csv_source(["assessment.csv"])
    schema_name = ds.schema_name

    with pytest.raises(RuntimeError, match="intentional"):
        async with seed_database(ds, db_connection, CSV_SRC_DIR):
            raise RuntimeError("intentional error")

    assert not await _schema_exists(db_connection, schema_name), (
        "Schema should be dropped even when an exception occurs inside the context"
    )


def test_csv_source_without_content_url_is_refused():
    """A CSV node without 'contentUrl' cannot be loaded: refused when the AP is parsed."""
    with pytest.raises(ValueError, match="contentUrl"):
        CsvSetDataSource(base_node=CsvSet(name="csvs"), data_nodes=[Data(name="assessment.csv")])


def test_table_names_keep_their_underscores():
    """A query names `relf1__circuits` after `relf1__circuits.csv`."""
    ds = _make_csv_source(["relf1__circuits.csv", "Movie Countries.csv"])
    assert ds.table_names == ["relf1__circuits", "movie_countries"]


@pytest.mark.asyncio
async def test_columns_get_the_type_all_their_values_fit(db_connection: AsyncConnection, tmp_path: Path):
    """CSV text becomes integers, numbers, dates, timestamps and booleans where every value
    fits, so that `position = 1` or SUM(points) work; \\N and empty cells are NULL."""
    (tmp_path / "csvs").mkdir()
    (tmp_path / "csvs" / "results.csv").write_text(
        "position,points,day,born,code,driver,empty,phone,won,flag\n"
        "1,25.5,2024-03-02,1985-01-07T00:00:00Z,007,Hamilton,,+33612345678,True,t\n"
        "\\N,18,2024-03-09,\\N,044,\\N,,+442071234567,false,f\n"
        "3,,2024-03-16,1997-09-30T00:00:00Z,,Leclerc,,,,yes\n",
        encoding="utf-8")
    ds = _make_csv_source(["results.csv"])

    async with seed_database(ds, db_connection, tmp_path):
        cursor = await db_connection.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = 'results' ORDER BY ordinal_position", (ds.schema_name,))
        types = dict(await cursor.fetchall())
        cursor = await db_connection.execute(SQL(
            "SELECT driver, SUM(points) FROM {}.results WHERE (position = 1 OR position IS NULL) "
            "AND won IS NOT NULL "
            "GROUP BY driver ORDER BY driver").format(Identifier(ds.schema_name)))
        rows = await cursor.fetchall()

    assert types == {"position": "bigint", "points": "numeric", "day": "date",
                     "born": "timestamp with time zone",
                     # A leading zero or a "+" makes a code, not a number; no value at all stays text.
                     "code": "text", "driver": "text", "empty": "text", "phone": "text",
                     # Only the words true and false (any case) make a boolean.
                     "won": "boolean", "flag": "text"}
    assert rows == [("Hamilton", 25.5), (None, 18)]


@pytest.mark.asyncio
async def test_a_file_that_shows_up_late_in_the_mount_is_waited_for(tmp_path: Path):
    import asyncio

    from ap_explanation.repositories.seeders.csv import _wait_for

    late = tmp_path / "late.csv"
    asyncio.get_running_loop().call_later(1.5, late.write_text, "a\n1\n")

    await _wait_for(late, seconds=5)

    assert late.exists()
    missing = tmp_path / "never.csv"
    await _wait_for(missing, seconds=1)  # gives up, the caller's assert says why
    assert not missing.exists()
