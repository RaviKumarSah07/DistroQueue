"""Tests run against a real local Redis (docker compose up -d) on logical DB
15, kept separate from DB 0 (dev/manual use) so `flushdb()` here can never
wipe data you were poking at by hand. There's no mock-Redis layer in this
project on purpose: the correctness properties under test (atomic claims,
no double-processing) are exactly the properties a fake Redis would be
likely to get subtly wrong.
"""

from __future__ import annotations

import pytest

from distroqueue.broker import get_redis

TEST_REDIS_URL = "redis://localhost:6391/15"


@pytest.fixture()
def r():
    client = get_redis(TEST_REDIS_URL)
    client.flushdb()
    yield client
    client.flushdb()
    client.close()
