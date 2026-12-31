#!/usr/bin/env python
"""Full-text search expressions for SingleStoreDB."""
from __future__ import annotations

from typing import Any
from typing import List
from typing import Optional

from sqlalchemy import exc
from sqlalchemy import inspect
from sqlalchemy.sql import coercions
from sqlalchemy.sql import elements
from sqlalchemy.sql import roles
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.selectable import FromClause
from sqlalchemy.sql.selectable import TableClause
from sqlalchemy.sql.visitors import InternalTraversal


def _as_table(target: Any) -> Optional[TableClause]:
    """Return the table for a Table or mapped class, or None for anything else."""
    if isinstance(target, TableClause):
        return target
    if isinstance(target, FromClause):
        raise exc.ArgumentError(
            'match() takes a Table or a mapped class, not %r' % (target,),
        )
    insp = inspect(target, raiseerr=False)
    if getattr(insp, 'is_mapper', False):
        return insp.local_table
    return None


class match(elements.ColumnElement):
    """
    SingleStoreDB full-text search: ``MATCH (...) AGAINST (...)``.

    Pass a table (or mapped class) to search a ``FULLTEXT USING VERSION 2``
    index, which compiles to ``MATCH (TABLE <table>) AGAINST (<expr>)``.
    Pass one or more columns to search a version 1 ``FULLTEXT`` index, which
    compiles to ``MATCH (<col>, ...) AGAINST (<expr>)``.

    SingleStoreDB has no search modes such as ``IN BOOLEAN MODE``. Operators
    like ``+``, ``-``, ``AND``, ``OR`` and quoted phrases go in the search
    string itself. Version 2 search strings use Lucene syntax, so they can
    also name a column, as in ``'title:database'``.

    Parameters
    ----------
    *targets : Table, mapped class or columns
        Either a single table or mapped class, or one or more columns.
    against : str or ColumnElement, keyword-only
        The search expression. SingleStoreDB only accepts constant values here.

    Examples
    --------
    Version 2 index, searching the whole table:

    >>> select(articles.c.id).where(
    ...     match(articles, against='title:database AND body:analytics'),
    ... )

    Version 1 index, searching some columns:

    >>> select(articles.c.id).where(
    ...     match(articles.c.title, articles.c.body, against='+database -mysql'),
    ... )

    The relevance score, for ordering:

    >>> score = match(articles, against='body:database').label('score')
    >>> select(articles.c.id, score).order_by(score.desc())

    A single column also works with the standard ``column.match()`` operator,
    which compiles to the version 1 form.

    """

    __visit_name__ = 'singlestoredb_match'

    inherit_cache = True

    _traverse_internals = [
        ('table', InternalTraversal.dp_clauseelement),
        ('columns', InternalTraversal.dp_clauseelement_list),
        ('against', InternalTraversal.dp_clauseelement),
    ]

    def __init__(self, *targets: Any, against: Any) -> None:
        if not targets:
            raise exc.ArgumentError('match() needs a table or at least one column')

        table = _as_table(targets[0])
        self.table: Optional[TableClause] = table
        self.columns: List[Any] = []

        if table is not None:
            if len(targets) > 1:
                raise exc.ArgumentError(
                    'match() takes either one table or a list of columns, not both',
                )
        else:
            for target in targets:
                if _as_table(target) is not None:
                    raise exc.ArgumentError(
                        'match() takes either one table or a list of columns, '
                        'not both',
                    )
                self.columns.append(
                    coercions.expect(roles.ExpressionElementRole, target),
                )

        self.against = coercions.expect(roles.ExpressionElementRole, against)

        # MATCH returns a relevance score, 0 for rows that don't match.
        # A Boolean type here would make WHERE render it as `MATCH (...) = 1`.
        self.type = sqltypes.Float()

    @property
    def _from_objects(self) -> List[Any]:
        if self.table is not None:
            return [self.table]
        return [f for c in self.columns for f in c._from_objects]
