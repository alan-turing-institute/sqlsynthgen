"""Utilities for testing."""  # pylint: disable=too-many-lines
import asyncio
import os
import random
import re
import shutil
import string
import sys
import time
import traceback
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import MutableSequence, Sequence, Set
from functools import lru_cache
from importlib import resources
from pathlib import Path
from subprocess import run
from tempfile import mkdtemp, mkstemp
from typing import Any, Iterable, Mapping
from unittest import TestCase

import duckdb
import parsy
import sqlalchemy
import testing.postgresql
import yaml
from prettytable import PrettyTable
from pytest import mark
from sqlalchemy import Engine, MetaData, create_engine, insert, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session
from sqlalchemy.schema import CreateSchema, DropSchema
from sqlalchemy_utils import create_database

from datafaker import settings
from datafaker.create import create_db_data_into, create_db_tables_into
from datafaker.db_utils import (
    MaybeAsyncEngine,
    create_db_engine,
    create_db_engine_dst,
    get_sync_engine,
    sorted_non_vocabulary_tables,
)
from datafaker.interactive.base import DbCmd
from datafaker.make import make_src_stats, make_tables_file
from datafaker.serialize_metadata import dict_to_metadata, metadata_to_dict
from datafaker.theme import ThemeEntry, set_active_theme
from datafaker.utils import T, logger


@lru_cache(1)
def get_test_settings(
    src_dsn="postgresql://suser:spassword@shost:5432/sdbname",
    dst_dsn="postgresql://duser:dpassword@dhost:5432/ddbname",
    src_schema=None,
    dst_schema=None,
) -> settings.Settings:
    """Get a Settings object that ignores .env files and environment variables."""

    return settings.Settings(
        src_dsn=src_dsn,
        dst_dsn=dst_dsn,
        src_schema=src_schema,
        dst_schema=dst_schema,
        # To stop any local .env files influencing the test
        # The mypy ignore can be removed once we upgrade to pydantic 2.
        _env_file=None,  # ty: ignore[unknown-argument]
    )


class TestDatabaseBase(ABC):
    """Abstract base class for test databases."""

    @classmethod
    @abstractmethod
    def skip(cls) -> str | None:
        """Returns an error message if this database type is not available."""

    @classmethod
    def setup(cls) -> None:
        """Set up the class."""

    @classmethod
    def final(cls) -> None:
        """Clean up the class."""

    @abstractmethod
    def close(self) -> None:
        """Tear down the test database."""

    @abstractmethod
    def open(self) -> None:
        """Open a fresh test database (closing any previous)."""

    @abstractmethod
    def get_dsn(self, database_name: str | None) -> str:
        """Get the DSN for the test database."""

    @abstractmethod
    def run_sql(self, sql_file: Path) -> None:
        """Run the provided SQL file on the test database."""

    def get_schema(self) -> str | None:
        """Get the schema of this database, if it is necessary."""
        return None

    def create_empty(self) -> None:
        """Create an empty database and return the DSN string."""
        dsn = self.get_dsn("dst")
        create_database(dsn)


class PostgresTestDb(TestDatabaseBase):
    """Postgres test database."""

    Postgresql = None

    @classmethod
    def skip(cls) -> str | None:
        try:
            import psycopg2 as _psycopg2  # noqa: F401 pylint: disable=import-outside-toplevel
        except ImportError:
            return "psycopg2 not installed; run: poetry install --all-extras"
        if shutil.which("psql"):
            return None
        return "need to find 'psql': install PostgreSQL to enable"

    @classmethod
    def setup(cls) -> None:
        """Set up the test database."""
        cls.Postgresql = testing.postgresql.PostgresqlFactory(cache_initialized_db=True)

    def __init__(self) -> None:
        """Initialize the test database."""
        if self.Postgresql is None:
            self.setup()
        super().__init__()
        self.postgresql: Any = None
        self.open()

    def open(self) -> None:
        """Start the test database"""
        assert self.Postgresql is not None
        self.postgresql = self.Postgresql()  # pylint: disable=not-callable

    def close(self) -> None:
        """Tear down the test database."""
        if self.postgresql is not None:
            self.postgresql.terminate()

    @classmethod
    def final(cls) -> None:
        """Clean up after all testing"""
        if cls.Postgresql is not None:
            cls.Postgresql.clear_cache()

    def get_dsn(self, database_name: str | None) -> str:
        """Get the DSN for the test database."""
        if database_name:
            url = self.postgresql.url(database=database_name)
        else:
            url = self.postgresql.url()
        assert isinstance(url, str)
        return url

    def run_sql(self, sql_file: Path) -> None:
        """Run psql and pass a sql file as the --file option."""

        # If you need to update a .dump file, use
        # PGPASSWORD=password pg_dump \
        # --host=localhost \
        # --port=5432 \
        # --dbname=src \
        # --username=postgres \
        # --no-password \
        # --clean \
        # --create \
        # --insert \
        # --if-exists > tests/examples/FILENAME.dump

        # Clear and re-create the test database
        completed_process = run(
            ["psql", "-d", self.postgresql.url(), "-f", sql_file],
            capture_output=True,
            check=True,
        )
        # psql doesn't always return != 0 if it fails
        assert completed_process.stderr == b"", completed_process.stderr


class DuckTestDb(TestDatabaseBase):
    """Test DuckDB database."""

    SQL_REMOVALS_RE = re.compile(
        r"^(CREATE DATABASE .*;)|(\\.*)|(ALTER [^;]*;)|(\bUSING\s+btree)", re.MULTILINE
    )
    # Postgres' default stupid time format, ignoring time zone for now
    TIME_FORMAT_RE = re.compile(
        r"'([A-Z][a-z]+ \d+ \d\d:\d\d:\d\d \d\d\d\d) ([A-Z+\-0-9:]+)'"
    )

    @classmethod
    def skip(cls) -> str | None:
        """Return None because DuckDB always works."""
        return None

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Initialize DuckTestDb"""
        super().__init__(*args, **kwargs)
        self._duckdb_con: Any = None
        self._db_dir = Path(mkdtemp("duck"))
        self._make_con_string()

    def _make_con_string(self) -> None:
        """Make a fresh connection string."""
        self._db_path = self._db_dir / (
            "".join(random.choice(string.ascii_letters) for _ in range(8)) + ".db"
        )

    def open(self) -> None:
        """Start the test database"""
        self.close()
        self._make_con_string()

    def close(self) -> None:
        """Tear down the test database."""
        if self._duckdb_con is not None:
            self._duckdb_con.close()
            self._duckdb_con = None

    def get_dsn(self, database_name: str | None) -> str:
        """Get the DSN for the test database."""
        return f"duckdb:///{self._db_path}"

    def run_sql(self, sql_file: Path) -> None:
        """Run all the SQL commands in ``sql_file`` on the database."""
        with sql_file.open() as sql_fh:
            sql = sql_fh.read()
        # Remove Postgresisms that DuckDB doesn't understand
        sanitized1 = re.sub(self.SQL_REMOVALS_RE, "", sql)
        # Convert time formats
        sanitized = re.sub(
            self.TIME_FORMAT_RE,
            lambda tf: time.strftime(
                f"(TIMESTAMPTZ '%Y-%m-%d %H:%M:%S {tf.group(2)}')",
                time.strptime(tf.group(1), "%B %d %H:%M:%S %Y"),
            ),
            sanitized1,
        )
        # Postgres has default schema "public", so we must have the same
        duckdb_con = duckdb.connect(self._db_path)
        duckdb_con.execute("CREATE SCHEMA public;")
        duckdb_con.execute(sanitized)
        duckdb_con.close()

    def create_empty(self) -> None:
        """
        The standard SQLAlchemy database creation tool doesn't work for DuckDB.

        Thankfully, it is not necessary either.
        """
        return


class MsSqlTestDb(TestDatabaseBase):
    """MS-SQL Server test database.

    Requires the ``MSSQL_TEST_DSN`` environment variable to be set to a
    ``mssql+pyodbc://`` connection string pointing at a running SQL Server
    instance (e.g. the docker-compose ``mssql`` service).

    Tests that use this class are skipped automatically when the variable is
    absent or when a connection cannot be established.
    """

    _ENV_VAR = "MSSQL_TEST_DSN"
    _base_dsn: str = ""
    _CREATE_DATABASE_RE = re.compile(r"CREATE\s+DATABASE\s+([A-Za-z0-9_]+)\s+WITH\s.*;")
    _ALTER_DATABASE_RE = re.compile(
        r"ALTER\s+DATABASE\s+([A-Za-z0-9_]+)\s+OWNER\s+TO\s.*;"
    )
    _CONNECT_RE = re.compile(r"^\\connect\s+([A-Za-z0-9_]+)\s*$", re.MULTILINE)
    _PUBLIC_SCHEMA = re.compile(r"(\s)public\.")
    _GO_RE = re.compile(r"^\s*GO\s*$", re.MULTILINE)
    _EOL_RE = re.compile(r";$", re.MULTILINE)
    _TIMESTAMP_RE = re.compile(r"(TIMESTAMP)\s+WITH\s+TIME\s+ZONE", re.IGNORECASE)
    _ALTER_OWNER_RE = re.compile(
        r'ALTER\s+(TABLE|DATABASE|VIEW)\s+["A-Za-z0-9_.]+\s+OWNER\s+TO\s+[A-Za-z0-9_]+\s*;'
    )
    _ALTER_ONLY_RE = re.compile(r"ALTER\s+TABLE\s+ONLY\s+")
    _CREATE_INDEX_RE = re.compile(
        r"(CREATE\s+INDEX\s+[A-Za-z0-9_.]+\s+ON\s+[A-Za-z0-9_.]+\s+)"
        r"USING\s+[A-Za-z0-9_.]+\s+(\([A-Za-z0-9_., ]+\))\s*;"
    )
    _BOOLEAN_RE = re.compile(r"\bboolean\b", re.IGNORECASE)
    _TRUE_RE = re.compile(r"\btrue\b", re.IGNORECASE)
    _FALSE_RE = re.compile(r"\bfalse\b", re.IGNORECASE)
    _UUID_RE = re.compile(r"\buuid\b", re.IGNORECASE)
    _TEXT_RE = re.compile(r"\btext\b", re.IGNORECASE)

    @classmethod
    def get_test_db_dsn(cls) -> str:
        """Get the DSN for the master database to connect to."""
        return os.environ.get(
            cls._ENV_VAR,
            "mssql+pyodbc://sa:Datafaker!Test123"
            "@127.0.0.1:21433/master"
            "?driver=ODBC+Driver+18+for+SQL+Server"
            "&TrustServerCertificate=yes",
        )

    @classmethod
    def skip(cls) -> str | None:
        """Return a skip message if SQL Server is not reachable."""
        dsn = cls.get_test_db_dsn()
        try:
            import pyodbc as _pyodbc  # noqa: F401 pylint: disable=import-outside-toplevel
        except ImportError:
            return "pyodbc not installed; run: poetry install --all-extras"
        try:
            with create_engine(dsn).connect():
                pass
        except Exception as exc:  # pylint: disable=broad-except
            return f"cannot connect to MS-SQL ({exc})"
        return None

    @classmethod
    def setup(cls) -> None:
        """Store the base DSN for use by all instances."""
        cls._base_dsn = cls.get_test_db_dsn()

    def _generate_prefix(self) -> None:
        self.prefix = f"tmp{''.join(random.choices(string.digits, k=3))}_"

    def __init__(self):
        super().__init__()
        self.db_names = []
        self._generate_prefix()

    def open(self) -> None:
        """Nothing to open — SQL Server runs externally."""
        self._generate_prefix()

    def close(self) -> None:
        self._drop_databases_then(self.db_names, [])
        self.db_names = []

    def get_dsn(self, database_name: str | None) -> str:
        """Return a DSN pointing at ``database_name`` within the SQL Server instance."""
        if not database_name:
            return self._base_dsn

        url = make_url(self._base_dsn)
        return url.set(database=self.prefix + database_name).render_as_string(
            hide_password=False
        )

    def _get_connection_string(self, db_name: str) -> str:
        """Get a connection string for the named database."""
        url = make_url(self._base_dsn)
        return (
            f"DRIVER={{ODBC Driver 18 for SQL Server}};"
            f"SERVER={url.host},{url.port or 21433};"
            f"DATABASE={db_name};"
            f"UID={url.username};PWD={url.password};"
            "TrustServerCertificate=yes;"
        )

    def _drop_databases_then(self, db_names: list[str], execs: list[str]) -> None:
        """Drop the database ``db_name`` and maybe execute a command."""
        import pyodbc  # noqa: F401 pylint: disable=import-outside-toplevel

        conn_str = self._get_connection_string("master")
        with pyodbc.connect(  # pylint: disable=c-extension-no-member
            conn_str,
            autocommit=True,
        ) as conn:
            conn.execute("USE master")
            for db_name in db_names:
                conn.execute(
                    f"""IF DB_ID('{db_name}') IS NOT NULL
BEGIN
    ALTER DATABASE [{db_name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
    DROP DATABASE [{db_name}];
END"""
                )
            for ex in execs:
                sql = ex.strip()
                if sql:
                    conn.execute(sql)

    def create_empty(self) -> None:
        """Drop (if exists) and create a fresh SQL Server database named ``dst``."""
        import pyodbc  # noqa: F401 pylint: disable=import-outside-toplevel

        qname = self.prefix + "dst"
        instructions = [
            f"CREATE DATABASE [{qname}]",
            f"USE [{qname}]",
        ]
        self._drop_databases_then([qname], instructions)
        self.db_names.append(qname)

        # SQL Server can take a moment to bring the new database fully online.
        # Poll until a connection succeeds rather than returning a DSN that
        # immediately produces TCP resets.
        db_conn_str = self._get_connection_string(qname)
        deadline = time.monotonic() + 30

        while True:
            try:
                with pyodbc.connect(  # pylint: disable=c-extension-no-member
                    db_conn_str,
                    autocommit=True,
                    timeout=5,
                ) as probe:
                    probe.execute("SELECT 1")
                break
            except pyodbc.Error:  # pylint: disable=c-extension-no-member
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.5)

    def run_sql(self, sql_file: Path) -> None:
        """Execute a T-SQL file via pyodbc, splitting batches on GO."""
        sql = sql_file.read_text(encoding="utf-8")
        # Which databases are we creating?
        db_names = self._CREATE_DATABASE_RE.findall(sql)
        self.db_names = [self.prefix + name for name in db_names]
        # Get rid of parameters MSSQL does not understand
        sql = self._CREATE_DATABASE_RE.sub(
            f"CREATE DATABASE {self.prefix}\\1;\nGO\n", sql
        )
        # Get rid of ownership change
        sql = self._ALTER_DATABASE_RE.sub("", sql)
        # Turn \connect into USE
        sql = self._CONNECT_RE.sub(f"USE {self.prefix}\\1;", sql)
        # Get rid of public. (preceded by space)
        sql = self._PUBLIC_SCHEMA.sub("\\1", sql)
        # Get rid of WITH TIME ZONE
        sql = self._TIMESTAMP_RE.sub("DATETIME2", sql)
        # Get rid of changing owner
        sql = self._ALTER_OWNER_RE.sub("", sql)
        # Get rid of ONLY
        sql = self._ALTER_ONLY_RE.sub("ALTER TABLE ", sql)
        # Get USING out of CREATE INDEX
        sql = self._CREATE_INDEX_RE.sub("\\1\\2;", sql)
        # BOOLEAN -> BIT
        sql = self._BOOLEAN_RE.sub("BIT", sql)
        sql = self._TRUE_RE.sub("1", sql)
        sql = self._FALSE_RE.sub("0", sql)
        # UUID -> UNIQUEIDENTIFIER
        sql = self._UUID_RE.sub("UNIQUEIDENTIFIER", sql)
        # TEXT -> NVARCHAR(450), the largest unicode text that have a unique constaint
        sql = self._TEXT_RE.sub("NVARCHAR(450)", sql)
        sql = self._EOL_RE.sub(";\nGO", sql)
        self._drop_databases_then(
            self.db_names,
            self._GO_RE.split(sql),
        )


def _floating_point():
    """Get a parser for a floating-point number."""
    return parsy.regex(r"-?[0-9]+(?:\.[0-9]+)?(?:e[\+\-]?[0-9]+)?").map(float)


def _stringi(m: str):
    """Get a case-insensitive parser for a string (returns ``m``)."""
    return parsy.string(m, transform=lambda s: s.upper())


def _boolean_value():
    """Get a parser for boolean values."""
    return _stringi("TRUE").result(True) | _stringi("FALSE").result(False)


def generate(s: str):
    """Return a ty friendly parsy generate decorator."""
    return lambda fn: parsy.generate(fn).desc(s)  # pylint: disable=no-member


@generate("SQL string")
def _string_value():
    """Parse for SQL string values."""
    yield parsy.string("'")
    chars = yield (
        parsy.string("''").result("'") | parsy.test_char(lambda c: c != "'", "not '")
    ).many()
    yield parsy.string("'")
    return "".join(chars)


def _sql_literal():
    """Get a parser for a literal value."""
    return (
        _floating_point()
        | _stringi("NULL").result(None)
        | _boolean_value()
        | _string_value
    )


@generate("INSERT INTO clause")
def _insert_into():
    """Parse INSERT INTO table VALUES (u, v, w)"""
    yield parsy.string("INSERT INTO ")
    table_name = yield parsy.regex("[A-Za-z_][A-Za-z0-9_.]*")
    yield parsy.string(" VALUES ")
    arguments = yield (
        parsy.string("(") >> _sql_literal().sep_by(parsy.string(", "))
    ) << parsy.string(")")
    return (table_name, arguments)


class SnowflakeTestDb(TestDatabaseBase):
    """Test Snowflake database."""

    _SQL_REMOVALS_RE = re.compile(
        r"^(CREATE DATABASE .*;)|(\\.*)|(ALTER [^;]* OWNER TO [^;]*;)|(\bUSING\s+btree)|(\-\-.*$)",
        re.MULTILINE,
    )
    # Postgres' default stupid time format, ignoring time zone for now
    _TIME_FORMAT_RE = re.compile(
        r"'([A-Z][a-z]+ \d+ \d\d:\d\d:\d\d \d\d\d\d) ([A-Z+\-0-9:]+)'"
    )
    _EOL_RE = re.compile(r";$", re.MULTILINE)
    _PUBLIC_SCHEMA = re.compile(r"(\s)public\.")
    _ALTER_TABLE = re.compile(r"(ALTER\s+TABLE\s+)ONLY\s+")
    _CREATE_TABLE = re.compile(
        r"\bCREATE[ \r\n\t]+TABLE[ \r\n\t]+([a-zA-Z_0-9.]+)[ \r\n\t]*\(([^;]*)\)"
    )
    _TABLE_COLUMNS = re.compile(r"(?:^|,)[ \r\n\t]*([A-Za-z0-9_]+)[ \r\n\t]+")
    _INSERT_INTO = re.compile(
        r"INSERT[ \r\n\t]+INTO[ \r\n\t]+([A-Za-z0-9_]+)[ \r\n\t]+VALUES[ \r\n\t]+\(([^;]*)\)"
    )

    _snowflake_engine: Engine | None = None

    @classmethod
    def get_snowflake_dsn(cls) -> str | None:
        """Get a Snowflake DSN, or None if the environment variables are not set."""
        return os.environ.get("SNOWFLAKE_TEST_DSN")

    @classmethod
    def skip(cls) -> str | None:
        """Return None if Snowflake is specified in the environment."""
        dsn = cls.get_snowflake_dsn()
        if dsn:
            return None
        return "Skipping Snowflake because the environment variables SNOWFLAKE_TEST_DSN is not set."

    @classmethod
    def setup(cls) -> None:
        """Set up the class."""
        cls.final()
        dsn = cls.get_snowflake_dsn()
        if dsn is not None:
            cls._snowflake_engine = create_engine(
                dsn,
                paramstyle="qmark",
                connect_args={
                    "paramstyle": "qmark",
                    "CLIENT_STAGE_ARRAY_BINDING_THRESHOLD": 65536,
                },
            )

    @classmethod
    def final(cls) -> None:
        """Clean up the class."""
        if cls._snowflake_engine is not None:
            cls._snowflake_engine.dispose()
            cls._snowflake_engine = None

    def execute_snowflake(self, commands: Iterable[Any]) -> bool:
        """Execute commands on the test Snowflake database."""
        if not self._snowflake_engine:
            return False
        with Session(self._snowflake_engine, autoflush=False) as session:
            for command in commands:
                session.execute(command)
        return True

    def execute_snowflake_sql(self, sqls: Iterable[str]) -> bool:
        """Execute SQL statements on the test Snowflake database."""
        return self.execute_snowflake(text(sql) for sql in sqls)

    def execute_snowflake_bulk_insert(
        self, table_name: str, data: list[dict[str, Any]]
    ) -> bool:
        """Insert the data specified into the table specified."""
        if not self._snowflake_engine or not data:
            return False
        metadata = MetaData()
        metadata.reflect(self._snowflake_engine)
        logger.info("Writing data to table %s", table_name)
        with Session(self._snowflake_engine) as session:
            session.execute(insert(metadata.tables[table_name]), data)
            session.commit()
        return True

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Initialize SnowflakeTestDb"""
        super().__init__(*args, **kwargs)
        random_part = "".join(random.choice(string.ascii_letters) for _ in range(8))
        time_part = time.strftime("%Y%m%d", time.gmtime())
        self._schema_name: str | None = f"test{random_part}_{time_part}"
        self._open_schema_name: str | None = None
        self.open()

    def open(self) -> None:
        """Start the test database"""
        self.close()
        assert self._schema_name
        if not self.execute_snowflake([CreateSchema(self._schema_name)]):
            logger.error("Could not create schema")
        self._open_schema_name = self._schema_name

    def close(self) -> None:
        """Tear down the test database."""
        if self._open_schema_name is not None:
            if not self.execute_snowflake([DropSchema(self._open_schema_name)]):
                logger.error("Could not drop schema")
            self._open_schema_name = None

    def get_dsn(self, database_name: str | None) -> str:
        """Get the DSN for the test database."""
        return self.get_snowflake_dsn() or ""

    def run_sql(self, sql_file: Path) -> None:  # pylint: disable=too-many-locals
        """Run all the SQL commands in ``sql_file`` on the database."""
        print("opening SQL file")
        with sql_file.open() as sql_fh:
            sql = sql_fh.read()
        # Remove Postgresisms that Snowflake doesn't understand
        sanitized2 = re.sub(self._SQL_REMOVALS_RE, "", sql)
        # remove public. from all objects
        sanitized1 = self._PUBLIC_SCHEMA.sub("\\1", sanitized2)
        # Convert time formats
        sanitized = re.sub(
            self._TIME_FORMAT_RE,
            lambda tf: time.strftime(
                f"(TIMESTAMPTZ '%Y-%m-%d %H:%M:%S {tf.group(2)}')",
                time.strptime(tf.group(1), "%B %d %H:%M:%S %Y"),
            ),
            sanitized1,
        )
        commands: list[str] = []
        table_column_list: dict[str, list[str]] = {}
        table_to_data: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for line1 in self._EOL_RE.split(sanitized):
            line = self._ALTER_TABLE.sub(lambda m: m.group(1), line1.strip())
            if create_table := self._CREATE_TABLE.search(line):
                table_name, table_defn = create_table.groups()
                table_column_list[table_name] = self._TABLE_COLUMNS.findall(table_defn)
                commands.append(line)
            elif self._INSERT_INTO.search(line):
                try:
                    (table_name, values) = _insert_into.parse(line)
                    if column_list := table_column_list.get(table_name):
                        value_map = {
                            col_name: values[i]
                            for i, col_name in enumerate(column_list[: len(values)])
                        }
                        table_to_data[table_name].append(value_map)
                    else:
                        logger.warning("Unexpected number of values: %s", line)
                except parsy.ParseError as e:
                    logger.warning("Could not parse INSERT INTO: %s", line)
                    logger.debug(e)
            elif line:
                commands.append(line)
        self.execute_snowflake_sql(commands)
        for table_name, data in table_to_data.items():
            self.execute_snowflake_bulk_insert(table_name, data)

    def get_schema(self) -> str | None:
        """Get the schema of this database."""
        return self._schema_name

    def create_empty(self) -> None:
        """Do nothing, we just use the empty schema ``open`` made in the test database."""
        return


class DatafakerTestCase(TestCase):
    """Parent class for all TestCases in datafaker."""

    schema_name: str | None = None
    use_asyncio = False
    examples_dir = Path("examples")
    dump_file_path: str | None = None
    database_name: str | None = None
    use_temporary_cwd = False
    copy_files: list[str] = []
    copy_from_directory: Path | None = None

    def get_abs_example_dir(self) -> Path:
        """Get an absolute path to the examples directory."""
        test_module = resources.files(sys.modules["tests"])
        trav = test_module.joinpath(str(self.examples_dir))
        assert isinstance(trav, Path)
        return trav

    def setUp(self) -> None:
        """Set up the test case with an actual orm.yaml file."""
        super().setUp()
        settings.get_settings.cache_clear()
        if self.use_temporary_cwd:
            self.start_dir = os.getcwd()
            self.working_dir = mkdtemp("test")
            if self.copy_from_directory is not None:
                from_dir = resources.files(sys.modules["tests"]) / str(
                    self.copy_from_directory
                )
                for cf in self.copy_files:
                    with resources.as_file(from_dir / cf) as cff:
                        shutil.copy(cff, self.working_dir)
            os.chdir(self.working_dir)

    def tearDown(self) -> None:
        if self.use_temporary_cwd:
            os.chdir(self.start_dir)
            shutil.rmtree(self.working_dir)
        super().tearDown()

    def assertReturnCode(  # pylint: disable=invalid-name
        self, result: Any, expected_code: int
    ) -> None:
        """Give details for a subprocess result and raise if it's not as expected."""
        code = result.exit_code if hasattr(result, "exit_code") else result.returncode
        if code != expected_code:
            print(result.exception)
            print(result.stdout)
            print(result.stderr)
            self.assertEqual(expected_code, code)

    def assertSuccess(self, result: Any) -> None:  # pylint: disable=invalid-name
        """Give details for a subprocess result and raise if the result isn't good."""
        self.assertReturnCode(result, 0)

    def assert_successful_and_no_output(self, result: Any) -> None:
        """Assert that a process was successful and no output was produced."""
        code = result.exit_code if hasattr(result, "exit_code") else result.returncode
        errors = []
        if code != 0:
            errors.append(f"Result code was {code} not 0.")
        if result.stdout:
            errors.append(f"Process unexpectedly produced output:\n{result.stdout}")
        if result.stderr:
            errors.append(f"Process unexpectedly produced error text:\n{result.stderr}")
        if errors:
            self.fail("\n".join(errors))

    def get_output(self, result: Any) -> set[str]:
        """Get all the lines output to stdout, having removed any superfluous lines."""
        return {
            line
            for line in result.stdout.split("\n")
            if line
            and not line.startswith("Going to open:")
            and not line.startswith("A browser window should have opened")
            and not line.startswith("Initiating login request")
        }

    def assertFailure(self, result: Any) -> None:  # pylint: disable=invalid-name
        """Give details for a subprocess result and raise if the result isn't bad."""
        self.assertReturnCode(result, 1)

    # pylint: disable=invalid-name
    def assertNoException(self, result: Any) -> None:
        """Assert that the result has no exception."""
        assert hasattr(result, "exception")
        if result.exception is None:
            return
        self.fail("".join(traceback.format_exception(result.exception)))

    def assert_greater_and_not_none(self, left: float | None, right: float) -> None:
        """
        Assert left is not None and greater than right
        """
        if left is None:
            self.fail("first argument is None")
        else:
            self.assertGreater(left, right)

    def assert_subset(self, set1: Set[T], set2: Set[T], msg: str | None = None) -> None:
        """Assert a set is a (non-strict) subset.

        :param set1: The asserted subset.
        :param set2: The asserted superset.
        :param msg: Optional message to use on failure instead of a list of
        differences.
        """
        try:
            difference = set1 - set2
        except TypeError as e:
            self.fail(f"invalid type when attempting set difference: {e}")
        except AttributeError as e:
            self.fail(f"first argument does not support set difference: {e}")

        if not difference:
            return

        lines = []
        if difference:
            lines.append("Items in the first set but not the second:")
            for item in difference:
                lines.append(repr(item))

        standard_msg = "\n".join(lines)
        self.fail(self._formatMessage(msg, standard_msg))

    def assert_str_in(self, needle: str | None, haystack: str | None) -> None:
        """Assert that the string ``needle`` is in the string ``haystack``."""
        if needle is None or haystack is None or needle not in haystack:
            self.fail(f"Expected {repr(needle)} to be found in {repr(haystack)}")

    def assert_str_not_in(self, needle: str, haystack: str) -> None:
        """Assert that the string ``needle`` is not in the string ``haystack``."""
        if needle in haystack:
            pos = haystack.index(needle)
            length = len(needle)
            trimmed = haystack
            if 120 < len(haystack):
                if 50 < pos:
                    trimmed = "... " + trimmed[pos - 46 :]
                    pos = 50
                if 120 < len(trimmed):
                    trimmed = trimmed[:116] + " ..."
                    if 117 < pos + length:
                        length = 117 - pos
            self.fail(
                f'Expected "{needle}" not to be found but:\n'
                + f"{trimmed}\n{' ' * pos}{'^' * length}"
            )


def print_sql_results(engine: Engine, sql: str) -> None:
    """
    Pretty print the result of some sql.
    """
    with engine.connect() as conn:
        results = conn.execute(sqlalchemy.text(sql)).fetchall()
        if len(results) == 0:
            print("No results returned")
            return
        pt = PrettyTable(results[0]._fields)
        to_print = min(len(results), 20)
        pt.add_rows(results[:to_print])  # type: ignore
        print(pt)
        skipped = len(results) - to_print
        if skipped:
            print(f"... and {skipped} more rows")


class RequiresDBTestCase(
    DatafakerTestCase
):  # pylint: disable=too-many-instance-attributes
    """
    A test case that only runs if a database (PostgreSQL or DuckDB) is installed.

    ``dump_file_path`` can be set to run in this postgres database.
    ``database_name`` is the name of the database referred to in dump_file_path.
    You can use ``self.dsn`` to retrieve the DSN of this database, ``self.engine``
    to get an engine to access the database and ``self.metadata`` to get metadata
    reflected from that engine.
    """

    database_type = PostgresTestDb

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Initialise RequiresDBTestCase."""
        super().__init__(*args, **kwargs)
        self.database: TestDatabaseBase | None = None
        self.metadata = MetaData()
        self.engine: MaybeAsyncEngine
        self.sync_engine: Engine
        self.dst_database: TestDatabaseBase | None = None
        self.dst_metadata = MetaData()
        self.dst_engine: Engine | None = None

    @property
    def schema(self) -> str | None:
        """Get the schema name if it exists."""
        if self.database is None:
            return None
        if self.schema_name is not None:
            return self.schema_name
        # Snowflake, for example, makes its own schema name for each test database
        return self.database.get_schema()

    @property
    def dst_schema_name(self) -> str | None:
        """Get the schema name for the destination database."""
        if self.dst_database is None:
            return None
        return self.dst_database.get_schema()

    @property
    def dst_dsn(self) -> str:
        """Get the database connection string."""
        assert self.dst_database is not None
        return self.dst_database.get_dsn("dst")

    def _create_engine(self) -> None:
        assert self.database is not None
        self.engine = create_db_engine(
            self.database.get_dsn(self.database_name),
            schema_name=self.schema,
            use_asyncio=self.use_asyncio,
        )
        self.sync_engine = get_sync_engine(self.engine)

    @classmethod
    def setUpClass(cls) -> None:
        cls.database_type.setup()
        return super().setUpClass()

    def setUp(self) -> None:
        super().setUp()
        set_active_theme(ThemeEntry.NONE)
        if self.database is None:
            self.database = self.database_type()
        else:
            self.database.open()
        if self.dump_file_path is not None:
            self.database.run_sql(self.get_abs_example_dir() / self.dump_file_path)
        self._create_engine()
        self.metadata.reflect(self.sync_engine)

    def tearDown(self) -> None:
        assert self.database is not None
        if hasattr(self, "sync_engine"):
            self.sync_engine.dispose()
        if self.dst_engine is not None:
            self.dst_engine.dispose()
        if self.dst_database is not None:
            self.dst_database.close()
        self.database.close()
        super().tearDown()

    @classmethod
    def tearDownClass(cls) -> None:
        super().tearDownClass()
        cls.database_type.final()

    def sql(self, sql: str) -> None:
        """
        Execute some SQL against the source database.

        This method is useful during debugging.
        """
        print_sql_results(self.sync_engine, sql)

    def dst_sql(self, sql: str) -> None:
        """
        Execute some SQL against the destination database.

        This method is useful during debugging.
        """
        if self.dst_engine is not None:
            print_sql_results(self.dst_engine, sql)
        else:
            print("No destination engine")

    def _create_engine_dst(self):
        self.dst_engine = get_sync_engine(
            create_db_engine_dst(
                self.dst_dsn,
                schema_name=self.dst_schema_name,
                use_asyncio=self.use_asyncio,
            )
        )

    def make_destination_database(self) -> None:
        """Make an empty destination database."""
        if self.dst_database is None:
            self.dst_database = self.database_type()
        else:
            self.dst_database.open()
        self.dst_database.create_empty()
        self._create_engine_dst()

    @property
    def dsn(self) -> str:
        """Get the database connection string."""
        assert self.database is not None
        return self.database.get_dsn(self.database_name)


# pylint: disable=too-many-instance-attributes
class GeneratesDBTestCase(RequiresDBTestCase):
    """A test case for which a database is generated."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Initialise a GeneratedDB test case."""
        super().__init__(*args, **kwargs)
        self.generators_file_path = ""
        self.stats_fd = 0
        self.stats_file_path = ""
        self.config_file_path = ""
        self.config_fd = 0
        self.dst_database: TestDatabaseBase | None = None

    def setUp(self) -> None:
        """Set up the test case with an actual orm.yaml file."""
        super().setUp()
        # Generate the `orm.yaml` from the database
        (self.orm_fd, self.orm_file_path) = mkstemp(".yaml", "orm_", text=True)
        with os.fdopen(self.orm_fd, "w", encoding="utf-8") as orm_fh:
            orm_fh.write(make_tables_file(self.dsn, self.schema, False))
        # Create a separate empty destination database
        self.make_destination_database()

    def set_configuration(self, config: Mapping[str, Any]) -> None:
        """Accepts a configuration file, writes it out."""
        (self.config_fd, self.config_file_path) = mkstemp(".yaml", "config_", text=True)
        with os.fdopen(self.config_fd, "w", encoding="utf-8") as config_fh:
            config_fh.write(yaml.dump(config))

    def get_src_stats(self, config: Mapping[str, Any]) -> dict[str, Any]:
        """
        Runs `make-stats` producing `src-stats.yaml`.

        :return: Python dictionary representation of the contents of the src-stats file
        """
        loop = asyncio.new_event_loop()
        src_stats = loop.run_until_complete(
            make_src_stats(self.dsn, config, self.schema)
        )
        loop.close()
        (self.stats_fd, self.stats_file_path) = mkstemp(
            ".yaml", "src_stats_", text=True
        )
        with os.fdopen(self.stats_fd, "w", encoding="utf-8") as stats_fh:
            stats_fh.write(yaml.dump(src_stats))
        return src_stats

    def create_tables(self, config: Mapping[str, Any]) -> None:
        """Create tables in the output DB."""
        assert self.dst_engine is not None
        dm = metadata_to_dict(self.metadata, None, self.dst_engine, None)
        self.dst_metadata = dict_to_metadata(dm, config)
        create_db_tables_into(self.dst_metadata, self.dst_dsn, self.dst_schema_name)

    def create_data(self, config: Mapping[str, Any], num_passes: int = 1) -> None:
        """Create fake data in the DB."""
        # `create-data` with all this stuff
        if self.stats_file_path is None:
            src_stats = None
        else:
            with Path(self.stats_file_path).open(encoding="utf-8") as fh:
                src_stats = yaml.load(fh, yaml.SafeLoader)
        metadata = self.metadata if self.dst_engine is None else self.dst_metadata
        create_db_data_into(
            sorted_non_vocabulary_tables(metadata, config),
            config,
            src_stats,
            num_passes,
            self.dst_dsn,
            self.dst_schema_name,
            metadata,
        )

    def generate_data(
        self, config: Mapping[str, Any], num_passes: int = 1
    ) -> Mapping[str, Any]:
        """
        Replaces the destination DB's data with fresh generated data.
        :return: A Python dictionary representation of the src-stats.yaml file, for what it's worth.
        """
        self.set_configuration(config)
        src_stats = self.get_src_stats(config)
        self.create_tables(config)
        self.create_data(config, num_passes)
        return src_stats


class TestDbCmdMixin(DbCmd):
    """A mixin for capturing output from interactive commands."""

    def __init__(self, *args: Any, print_tables: bool = False, **kwargs: Any) -> None:
        """Initialize a TestDbCmdMixin"""
        super().__init__(*args, **kwargs)
        self._print_tables = print_tables
        self.reset()

    def reset(self) -> None:
        """Reset all the debug messages collected so far."""
        self.messages: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.headings: Sequence[str] = []
        self.rows: Sequence[Sequence[str]] = []
        self.column_items: MutableSequence[Sequence[str]] = []
        self.columns: Mapping[str, Sequence[Any]] = {}

    # pylint: disable=redefined-outer-name
    def print(self, text: str, *args: Any, **kwargs: Any) -> None:
        """Capture the printed message."""
        self.messages.append((text, args, kwargs))

    def print_table(
        self, headings: Sequence[str], rows: Sequence[Sequence[str]]
    ) -> None:
        """Capture the printed table."""
        self.headings = headings
        self.rows = rows
        if self._print_tables:
            super().print_table(headings, rows)

    def print_table_by_columns(self, columns: Mapping[str, Sequence[str]]) -> None:
        """Capture the printed table."""
        self.columns = columns

    # pylint: disable=arguments-renamed
    def columnize(
        self,
        list: list[str] | None,  # pylint: disable=redefined-builtin
        displaywidth: int = 80,
    ) -> None:
        """Capture the printed table."""
        if list is not None:
            self.column_items.append(list)

    def ask_save(self) -> str:
        """Quitting always works without needing to ask the user."""
        return "yes"

    def get_roles_from_columns_output(self, column: str) -> set[str]:
        """Get the roles in the named column from the ``columns`` command output."""
        name_index = self.headings.index("name")
        our_rows = [r for r in self.rows if r[name_index] == column]
        assert len(our_rows) == 1
        role_index = self.headings.index("roles")
        roles = our_rows[0][role_index].split(", ")
        if roles == [""]:
            return set()
        return set(roles)


class DuckDbMixin:
    """RequiresDBTestCase mixin for DuckDB."""

    database_type = DuckTestDb


@mark.mssql
class MsSqlMixin:
    """RequiresDBTestCase mixin for MsSql."""

    schema_name = None
    database_type = MsSqlTestDb


@mark.snowflake
class SnowflakeMixin:
    """RequiresDBTestCase mixin for Snowflake."""

    schema_name = None
    database_type = SnowflakeTestDb
