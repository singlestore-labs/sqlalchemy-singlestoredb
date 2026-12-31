"""Tests for full-text search with MATCH ... AGAINST."""
from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import Column
from sqlalchemy import exc
from sqlalchemy import Integer
from sqlalchemy import MetaData
from sqlalchemy import select
from sqlalchemy import String
from sqlalchemy import Table
from sqlalchemy import Text
from sqlalchemy import text
from sqlalchemy.orm import declarative_base

from sqlalchemy_singlestoredb import FullTextIndex
from sqlalchemy_singlestoredb import match
from sqlalchemy_singlestoredb.base import SingleStoreDBDialect

try:
    from sqlalchemy.dialects.mysql import match as mysql_match
except ImportError:  # SQLAlchemy older than 1.4.19
    mysql_match = None


def _articles(name: str = 'articles') -> Table:
    return Table(
        name, MetaData(),
        Column('id', Integer, primary_key=True),
        Column('title', String(200)),
        Column('body', Text),
    )


def _sql(stmt: Any, literal_binds: bool = False) -> str:
    compiled = stmt.compile(
        dialect=SingleStoreDBDialect(),
        compile_kwargs={'literal_binds': literal_binds},
    )
    return ' '.join(str(compiled).split())


class TestColumnMatchOperator:
    """``column.match()`` must compile to SQL that SingleStore accepts."""

    def test_match_has_no_search_mode(self) -> None:
        articles = _articles()
        stmt = select(articles.c.id).where(articles.c.body.match('database'))
        assert _sql(stmt) == (
            'SELECT articles.id FROM articles '
            'WHERE MATCH (articles.body) AGAINST (%(body_1)s)'
        )

    def test_not_match(self) -> None:
        articles = _articles()
        stmt = select(articles.c.id).where(~articles.c.body.match('database'))
        assert _sql(stmt) == (
            'SELECT articles.id FROM articles '
            'WHERE NOT MATCH (articles.body) AGAINST (%(body_1)s)'
        )

    def test_literal_binds(self) -> None:
        articles = _articles()
        stmt = select(articles.c.id).where(articles.c.body.match('+data -base'))
        assert _sql(stmt, literal_binds=True).endswith(
            "WHERE MATCH (articles.body) AGAINST ('+data -base')",
        )


@pytest.mark.skipif(
    mysql_match is None,
    reason='sqlalchemy.dialects.mysql.match needs SQLAlchemy 1.4.19+',
)
class TestMySQLMatchConstruct:
    """The MySQL ``match`` construct, minus the modes SingleStore lacks."""

    def test_multiple_columns(self) -> None:
        articles = _articles()
        expr = mysql_match(articles.c.title, articles.c.body, against='data')
        assert _sql(select(articles.c.id).where(expr)).endswith(
            'WHERE MATCH (articles.title, articles.body) AGAINST (%(param_1)s)',
        )

    def test_boolean_mode_is_dropped(self) -> None:
        # SingleStore always accepts +, - and the other operators in the
        # search string, so boolean mode is the only mode it has.
        articles = _articles()
        expr = mysql_match(articles.c.body, against='+data').in_boolean_mode()
        assert _sql(select(articles.c.id).where(expr)).endswith(
            'WHERE MATCH (articles.body) AGAINST (%(param_1)s)',
        )

    def test_natural_language_mode_is_rejected(self) -> None:
        articles = _articles()
        expr = mysql_match(
            articles.c.body, against='data',
        ).in_natural_language_mode()
        with pytest.raises(exc.CompileError, match='IN NATURAL LANGUAGE MODE'):
            _sql(select(articles.c.id).where(expr))

    def test_query_expansion_is_rejected(self) -> None:
        articles = _articles()
        expr = mysql_match(articles.c.body, against='data').with_query_expansion()
        with pytest.raises(exc.CompileError, match='WITH QUERY EXPANSION'):
            _sql(select(articles.c.id).where(expr))


class TestMatchConstruct:
    """The SingleStore ``match`` construct."""

    def test_table_form(self) -> None:
        articles = _articles()
        stmt = select(articles.c.id).where(match(articles, against='body:database'))
        assert _sql(stmt) == (
            'SELECT articles.id FROM articles '
            'WHERE MATCH (TABLE articles) AGAINST (%(param_1)s)'
        )

    def test_table_form_literal_binds(self) -> None:
        articles = _articles()
        stmt = select(articles.c.id).where(match(articles, against='title:data'))
        assert _sql(stmt, literal_binds=True).endswith(
            "WHERE MATCH (TABLE articles) AGAINST ('title:data')",
        )

    def test_table_form_quotes_name(self) -> None:
        articles = _articles('select')
        stmt = select(articles.c.id).where(match(articles, against='data'))
        assert 'MATCH (TABLE `select`) AGAINST' in _sql(stmt)

    def test_table_form_with_schema(self) -> None:
        articles = Table(
            'articles', MetaData(),
            Column('id', Integer, primary_key=True),
            Column('body', Text),
            schema='docs',
        )
        stmt = select(articles.c.id).where(match(articles, against='data'))
        assert 'MATCH (TABLE docs.articles) AGAINST' in _sql(stmt)

    def test_orm_class(self) -> None:
        Base = declarative_base()

        class Article(Base):  # type: ignore
            __tablename__ = 'articles'
            id = Column(Integer, primary_key=True)
            body = Column(Text)

        stmt = select(Article.id).where(match(Article, against='body:data'))
        assert _sql(stmt).endswith(
            'WHERE MATCH (TABLE articles) AGAINST (%(param_1)s)',
        )

    def test_column_form(self) -> None:
        articles = _articles()
        expr = match(articles.c.title, articles.c.body, against='data')
        assert _sql(select(articles.c.id).where(expr)).endswith(
            'WHERE MATCH (articles.title, articles.body) AGAINST (%(param_1)s)',
        )

    def test_score_in_select_list(self) -> None:
        articles = _articles()
        score = match(articles, against='data').label('score')
        assert _sql(select(articles.c.id, score)) == (
            'SELECT articles.id, MATCH (TABLE articles) AGAINST (%(param_1)s) '
            'AS score FROM articles'
        )

    def test_needs_a_target(self) -> None:
        with pytest.raises(exc.ArgumentError):
            match(against='data')

    def test_table_cannot_mix_with_columns(self) -> None:
        articles = _articles()
        with pytest.raises(exc.ArgumentError):
            match(articles, articles.c.body, against='data')

    def test_cache_key(self) -> None:
        articles = _articles()
        other = _articles('other')

        def key(expr: Any) -> Any:
            return select(articles.c.id).where(expr)._generate_cache_key().key

        assert key(match(articles, against='a')) == key(match(articles, against='b'))
        assert key(match(articles, against='a')) != key(match(other, against='a'))
        assert key(match(articles, against='a')) != \
            key(match(articles.c.body, against='a'))


class TestFullTextSearchExecution:
    """Run full-text searches against a real server."""

    def _create(self, conn: Any, name: str, version: int) -> Table:
        table = Table(
            name, MetaData(),
            Column('id', Integer, primary_key=True),
            Column('title', String(200)),
            Column('body', Text),
            singlestoredb_full_text_index=FullTextIndex(
                'title', 'body', version=version,
            ),
        )
        with conn.begin():
            table.create(conn)
            conn.execute(
                table.insert(), [
                    {'id': 1, 'title': 'hello', 'body': 'big world'},
                    {'id': 2, 'title': 'goodbye', 'body': 'small world'},
                    {'id': 3, 'title': 'hello', 'body': 'small planet'},
                ],
            )
        # Make the new rows visible to the full-text index.
        conn.execute(text(f'OPTIMIZE TABLE {name} FLUSH'))
        return table

    def test_version_1_column_match(
        self, test_engine: Any, table_name_prefix: str, clean_tables: None,
    ) -> None:
        with test_engine.connect() as conn:
            table = self._create(conn, f'{table_name_prefix}ft_v1', version=1)

            stmt = select(table.c.id).where(table.c.body.match('world'))
            assert [r[0] for r in conn.execute(stmt.order_by(table.c.id))] == [1, 2]

            expr = match(table.c.title, table.c.body, against='+hello -planet')
            stmt = select(table.c.id).where(expr)
            assert [r[0] for r in conn.execute(stmt)] == [1]

    def test_version_2_table_match(
        self, test_engine: Any, table_name_prefix: str, clean_tables: None,
    ) -> None:
        with test_engine.connect() as conn:
            table = self._create(conn, f'{table_name_prefix}ft_v2', version=2)

            expr = match(table, against='title:hello AND body:small')
            assert [r[0] for r in conn.execute(select(table.c.id).where(expr))] == [3]
