"""Fixtures shared by every test."""

from __future__ import annotations

import socket
from collections.abc import Iterator

import pytest


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """
    Fail any test that tries to reach the network.

    The attempt is also reported after the test, because some code under test
    only warns about failed requests.
    """
    attempts: list[str] = []

    def refuse(host: object, *_args: object, **_kwargs: object) -> None:
        attempts.append(str(host))
        raise OSError(f"network access is blocked in tests: {host}")

    monkeypatch.setattr(socket, "getaddrinfo", refuse)
    monkeypatch.setattr(socket.socket, "connect", lambda _self, address: refuse(address))
    yield
    if attempts:
        pytest.fail(f"test tried to reach the network: {', '.join(sorted(set(attempts)))}")
