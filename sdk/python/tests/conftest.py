from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable, Iterator
from typing import Any

import httpx
import pytest

from conductor_client import AsyncClient, Client, _wire


class Blocking:
    """Makes an AsyncClient usable like a Client, so that one test covers both."""

    def __init__(self, target: Any, loop: asyncio.AbstractEventLoop) -> None:
        self._target = target
        self._loop = loop

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._target, name)
        return self._call(value) if callable(value) else Blocking(value, self._loop)

    def _call(self, function: Callable[..., Any]) -> Callable[..., Any]:
        def call(*args: Any, **kwargs: Any) -> Any:
            result = function(*args, **kwargs)
            if inspect.isasyncgen(result):
                return self._iterate(result)
            return self._loop.run_until_complete(result)

        return call

    def _iterate(self, generator: Any) -> Iterator[Any]:
        try:
            while True:
                try:
                    yield self._loop.run_until_complete(anext(generator))
                except StopAsyncIteration:
                    return
        finally:
            self._loop.run_until_complete(generator.aclose())


MakeClient = Callable[..., Any]


@pytest.fixture(params=["sync", "async"])
def make_client(request: pytest.FixtureRequest) -> Iterator[MakeClient]:
    """Makes a client of either kind. With ``handler``, that function answers
    its requests; otherwise they go out to ``url``."""
    loop = asyncio.new_event_loop()
    to_close: list[Callable[[], object]] = []

    def make(
        url: str | None = "http://conductor.test",
        api_key: str | None = "key",
        *,
        handler: Callable[[httpx.Request], httpx.Response] | None = None,
        **options: Any,
    ) -> Any:
        transport = httpx.MockTransport(handler) if handler else None
        if request.param == "sync":
            client = Client(url, api_key, http_client=httpx.Client(transport=transport), **options)
            to_close.append(client._http.close)
            return client
        aclient = AsyncClient(url, api_key, http_client=httpx.AsyncClient(transport=transport), **options)
        to_close.append(lambda: loop.run_until_complete(aclient._http.aclose()))
        return Blocking(aclient, loop)

    yield make
    for close in to_close:
        close()
    loop.close()


@pytest.fixture
def sandbox_worker() -> None:
    """Skips a test if no worker of the server at CONDUCTOR_URL runs sandboxes."""
    with Client() as client:
        workers = client.request("GET", "/v1/workers")
    if not any(w["status"] == "healthy" and "type.sandbox" in w.get("labels", {}) for w in workers):
        pytest.skip("no worker runs sandboxes")


@pytest.fixture
def delays(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Records how long a client would wait before it repeats a request, and
    makes it not wait."""
    recorded: list[float] = []
    real = _wire.retry_delay

    def fake(retry: int, response: httpx.Response | None = None) -> float | None:
        delay = real(retry, response)
        if delay is None:
            return None
        recorded.append(delay)
        return 0.0

    monkeypatch.setattr(_wire, "retry_delay", fake)
    return recorded
