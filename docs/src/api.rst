.. module:: sqlalchemy_singlestoredb
.. _api:

API Reference
=============

.. _api.functions:


Connections
-----------

Connections to SingleStoreDB should be done by creating an SQLAlchemy engine
first, then calling the :meth:`connect` method on that engine. See the
Getting Started section for more information.

The dialect class below is used by SQLAlchemy, but is typically
not worked with directly.


Dialect
.......

.. currentmodule:: sqlalchemy_singlestoredb.base

.. autosummary::
   :toctree: generated/

   SingleStoreDBDialect
   SingleStoreDBDialect.dbapi
   SingleStoreDBDialect.import_dbapi
   SingleStoreDBDialect.initialize
   SingleStoreDBDialect.create_connect_args


DDL Elements
------------

SingleStoreDB-specific DDL elements for table definition.

.. currentmodule:: sqlalchemy_singlestoredb

.. autosummary::
   :toctree: generated/

   ShardKey
   SortKey
   VectorKey
   MultiValueIndex
   FullTextIndex
   ColumnGroup


Table Types
-----------

Table storage type specifications for rowstore and columnstore tables.

.. autosummary::
   :toctree: generated/

   RowStore
   ColumnStore


Data Types
----------

SingleStoreDB-specific data types.

.. autosummary::
   :toctree: generated/

   VECTOR
   JSON
   PersistedColumn


Full-Text Search
----------------

``MATCH ... AGAINST`` expressions for tables with a :class:`FullTextIndex`.

.. autosummary::
   :toctree: generated/

   match
