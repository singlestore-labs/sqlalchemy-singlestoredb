"""Tests for transaction handling and session settings of the dialect."""
from __future__ import annotations

from typing import Any
from typing import List
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.engine import make_url

from sqlalchemy_singlestoredb.base import SingleStoreDBDialect


def _connect_params(url: str) -> dict[str, Any]:
    return SingleStoreDBDialect().create_connect_args(make_url(url))[1]


class TestConnectArgs:
    """The DB-API connection must start outside autocommit mode."""

    def test_mysql_protocol_disables_autocommit(self) -> None:
        params = _connect_params('singlestoredb://user:pw@db.example.com:3306/x')
        assert params['autocommit'] is False

    def test_explicit_autocommit_in_url_is_kept(self) -> None:
        params = _connect_params(
            'singlestoredb://user:pw@db.example.com:3306/x?autocommit=true',
        )
        assert params['autocommit'] is True

    @pytest.mark.parametrize('scheme', ['http', 'https'])
    def test_http_data_api_keeps_driver_default(self, scheme: str) -> None:
        params = _connect_params(
            f'singlestoredb+{scheme}://user:pw@db.example.com:9000/x',
        )
        assert params['driver'] == scheme
        assert params['autocommit'] is True


class TestSqlMode:
    """sql_mode defaults to TRADITIONAL and the URL can override it."""

    def test_mysql_protocol_defaults_to_traditional(self) -> None:
        params = _connect_params('singlestoredb://user:pw@db.example.com:3306/x')
        assert params['sql_mode'] == 'TRADITIONAL'

    def test_sql_mode_in_url_is_kept(self) -> None:
        params = _connect_params(
            'singlestoredb://user:pw@db.example.com:3306/x?sql_mode=ANSI_QUOTES',
        )
        assert params['sql_mode'] == 'ANSI_QUOTES'

    @pytest.mark.parametrize('scheme', ['http', 'https'])
    def test_http_data_api_sets_no_sql_mode(self, scheme: str) -> None:
        # The Data API has no session, so the driver cannot apply sql_mode.
        params = _connect_params(
            f'singlestoredb+{scheme}://user:pw@db.example.com:9000/x',
        )
        assert 'sql_mode' not in params


class TestIsolationLevel:
    """``isolation_level='AUTOCOMMIT'`` toggles the DB-API autocommit flag."""

    def test_autocommit_is_a_valid_level(self) -> None:
        dialect = SingleStoreDBDialect()
        assert 'AUTOCOMMIT' in dialect.get_isolation_level_values(None)

    def test_autocommit_level(self) -> None:
        conn = MagicMock(connection_params={'driver': 'mysql', 'host': 'h'})
        SingleStoreDBDialect().set_isolation_level(conn, 'AUTOCOMMIT')
        conn.autocommit.assert_called_once_with(True)
        conn.cursor.assert_not_called()

    @pytest.mark.parametrize('level', ['AUTOCOMMIT', 'READ COMMITTED'])
    @pytest.mark.parametrize(
        'params',
        [
            {'driver': 'https', 'host': 'db.example.com'},
            {'driver': 'mysql', 'host': 'singlestore.com'},
        ],
    )
    def test_http_data_api_is_untouched(
        self, level: str, params: dict[str, Any],
    ) -> None:
        conn = MagicMock(connection_params=params)
        SingleStoreDBDialect().set_isolation_level(conn, level)
        conn.autocommit.assert_not_called()
        conn.cursor.assert_not_called()

    def test_other_level_disables_autocommit(self) -> None:
        # spec= keeps SQLAlchemy 1.4 from unwrapping a mock ``dbapi_connection``.
        conn = MagicMock(spec=['autocommit', 'cursor', 'connection_params'])
        conn.connection_params = {'driver': 'mysql', 'host': 'h'}
        SingleStoreDBDialect().set_isolation_level(conn, 'READ COMMITTED')
        conn.autocommit.assert_called_once_with(False)
        executed = [c.args[0] for c in conn.cursor.return_value.execute.call_args_list]
        assert executed[0] == 'SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED'


def _run_connect_hooks(dialect: SingleStoreDBDialect, conn: Any) -> None:
    """Run the hooks ``create_engine`` runs on a new DB-API connection."""
    on_connect = dialect.on_connect()
    if on_connect is not None:
        on_connect(conn)
    # SQLAlchemy 2.x applies ``isolation_level`` in a separate built-in hook.
    builtin = getattr(dialect, '_builtin_onconnect', None)
    hook = builtin() if builtin is not None else None
    if hook is not None:
        hook(conn, None)


class TestOnConnect:
    """on_connect must not override the sql_mode passed to the driver."""

    def test_engine_isolation_level_is_applied(self) -> None:
        # SQLAlchemy 1.4 applies create_engine(isolation_level=...) through
        # the dialect's on_connect hook, so overriding it must keep that.
        conn = MagicMock(spec=['autocommit', 'cursor', 'connection_params'])
        conn.connection_params = {'driver': 'mysql', 'host': 'h'}
        _run_connect_hooks(SingleStoreDBDialect(isolation_level='AUTOCOMMIT'), conn)
        conn.autocommit.assert_called_once_with(True)

    def test_no_isolation_level_leaves_autocommit_alone(self) -> None:
        conn = MagicMock(spec=['autocommit', 'cursor', 'connection_params'])
        conn.connection_params = {'driver': 'mysql', 'host': 'h'}
        _run_connect_hooks(SingleStoreDBDialect(), conn)
        conn.autocommit.assert_not_called()

    def test_on_connect_keeps_server_sql_mode(self) -> None:
        on_connect = SingleStoreDBDialect().on_connect()
        conn = MagicMock()
        if on_connect is not None:
            on_connect(conn)
        executed: List[str] = [
            c.args[0] for c in conn.cursor.return_value.execute.call_args_list
        ]
        assert not [s for s in executed if 'sql_mode' in s.lower()]


def _is_http(engine: Engine) -> bool:
    return engine.url.get_driver_name() in ('http', 'https')


@pytest.fixture
def tx_table(
    test_engine: Engine, table_name_prefix: str, clean_tables: None,
) -> str:
    if _is_http(test_engine):
        pytest.skip('The HTTP Data API does not support transactions')
    name = f'{table_name_prefix}tx'
    with test_engine.begin() as conn:
        conn.execute(text(f'CREATE ROWSTORE TABLE {name} (id INT PRIMARY KEY)'))
    return name


def _ids(conn: Any, table: str) -> List[int]:
    return list(conn.execute(text(f'SELECT id FROM {table} ORDER BY id')).scalars())


class TestTransactions:
    """Live transaction semantics over the MySQL protocol."""

    def test_rollback_discards_changes(self, test_engine: Engine, tx_table: str) -> None:
        # An explicit begin() works the same on SQLAlchemy 1.4 (which would
        # otherwise autocommit the INSERT itself) and 2.x.
        with test_engine.connect() as conn:
            trans = conn.begin()
            conn.execute(text(f'INSERT INTO {tx_table} VALUES (1)'))
            with test_engine.connect() as other:
                assert _ids(other, tx_table) == []
            trans.rollback()
        with test_engine.connect() as conn:
            assert _ids(conn, tx_table) == []

    def test_failed_begin_block_is_rolled_back(
        self, test_engine: Engine, tx_table: str,
    ) -> None:
        with pytest.raises(Exception):
            with test_engine.begin() as conn:
                conn.execute(text(f'INSERT INTO {tx_table} VALUES (1)'))
                conn.execute(text(f'INSERT INTO {tx_table} VALUES (1)'))
        with test_engine.connect() as conn:
            assert _ids(conn, tx_table) == []

    def test_commit_persists_changes(self, test_engine: Engine, tx_table: str) -> None:
        with test_engine.begin() as conn:
            conn.execute(text(f'INSERT INTO {tx_table} VALUES (1)'))
        with test_engine.connect() as conn:
            assert _ids(conn, tx_table) == [1]

    def test_autocommit_isolation_level(
        self, test_engine: Engine, tx_table: str,
    ) -> None:
        auto = test_engine.execution_options(isolation_level='AUTOCOMMIT')
        with auto.connect() as conn:
            conn.execute(text(f'INSERT INTO {tx_table} VALUES (1)'))
            with test_engine.connect() as other:
                assert _ids(other, tx_table) == [1]
        # The pooled connection is back in transactional mode afterwards.
        with test_engine.connect() as conn:
            trans = conn.begin()
            conn.execute(text(f'INSERT INTO {tx_table} VALUES (2)'))
            trans.rollback()
            assert _ids(conn, tx_table) == [1]


def _session_sql_mode(engine: Engine) -> str:
    with engine.connect() as conn:
        return conn.execute(text('SELECT @@SESSION.sql_mode')).scalar()


def _traditional_sql_mode(engine: Engine) -> str:
    raw = engine.raw_connection()
    try:
        cur = raw.cursor()
        cur.execute("SET sql_mode = 'TRADITIONAL'")
        cur.execute('SELECT @@SESSION.sql_mode')
        mode = cur.fetchone()[0]
        cur.close()
    finally:
        raw.invalidate()
    return mode


def test_session_sql_mode_defaults_to_traditional(test_engine: Engine) -> None:
    if _is_http(test_engine):
        pytest.skip('The HTTP Data API applies its own per-request sql_mode')
    assert _session_sql_mode(test_engine) == _traditional_sql_mode(test_engine)


def test_session_sql_mode_from_url(test_engine: Engine) -> None:
    if _is_http(test_engine):
        pytest.skip('The HTTP Data API applies its own per-request sql_mode')
    engine = create_engine(
        test_engine.url.update_query_dict({'sql_mode': 'ANSI_QUOTES'}),
    )
    try:
        # SingleStore always keeps STRICT_ALL_TABLES in the session mode.
        assert 'ANSI_QUOTES' in _session_sql_mode(engine).split(',')
    finally:
        engine.dispose()


def test_engine_isolation_level_autocommit(test_engine: Engine) -> None:
    if _is_http(test_engine):
        pytest.skip('The HTTP Data API does not support transactions')
    engine = create_engine(test_engine.url, isolation_level='AUTOCOMMIT')
    try:
        with engine.connect() as conn:
            assert conn.exec_driver_sql('SELECT @@autocommit').scalar() == 1
    finally:
        engine.dispose()
