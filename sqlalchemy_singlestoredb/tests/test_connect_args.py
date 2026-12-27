"""Tests for the connection parameters built from a SQLAlchemy URL."""
from __future__ import annotations

from typing import Any
from typing import Dict

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.engine import URL

from sqlalchemy_singlestoredb import dialect

CREDENTIALS = [
    'plain',
    'a/b',
    'a@b',
    'a:b',
    'a+b',
    'a b',
    'a%b',
    'a%2Fb',
    'a?b',
    'a#b',
    '/@:+ %?#',
]


def connect_args(url: URL) -> Dict[str, Any]:
    args, kwargs = dialect().create_connect_args(url)
    assert args == []
    return kwargs


@pytest.mark.parametrize('password', CREDENTIALS)
def test_password_round_trips(password: str) -> None:
    url = URL.create(
        'singlestoredb', username='admin', password=password,
        host='example.com', port=3306, database='db',
    )
    out = connect_args(url)
    assert out['user'] == 'admin'
    assert out['password'] == password
    assert out['host'] == 'example.com'
    assert out['port'] == 3306
    assert out['database'] == 'db'


@pytest.mark.parametrize('user', CREDENTIALS)
def test_user_round_trips(user: str) -> None:
    url = URL.create(
        'singlestoredb', username=user, password='pw',
        host='example.com', port=3306,
    )
    out = connect_args(url)
    assert out['user'] == user
    assert out['password'] == 'pw'
    assert out['host'] == 'example.com'


def test_slash_in_password_from_url_string() -> None:
    # SQLAlchemy accepts an unescaped / in the password of a URL string.
    url = make_url('singlestoredb://admin:a/b@example.com:3306/db')
    assert url.password == 'a/b'
    out = connect_args(url)
    assert out['password'] == 'a/b'
    assert out['host'] == 'example.com'
    assert out['database'] == 'db'


def test_empty_password_is_kept() -> None:
    url = URL.create(
        'singlestoredb', username='admin', password='',
        host='example.com', port=3306,
    )
    assert connect_args(url)['password'] == ''


def test_ipv6_host() -> None:
    url = URL.create(
        'singlestoredb', username='admin', password='a/b',
        host='::1', port=3306,
    )
    out = connect_args(url)
    assert out['host'] == '::1'
    assert out['password'] == 'a/b'
