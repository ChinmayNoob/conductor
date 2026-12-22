"""Following a run, against a real HTTP server whose connections break."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest
from conftest import MakeClient
from test_client import RUN

from conductor_client import APIError, ConnectionFailedError, NotFoundError, Run, TaskOutput, _wire

# One connection: the parts to send, each on its own. CUT breaks the connection
# in the middle of the response; without it the response ends properly. A
# number is an HTTP status to refuse with.
CUT = b""
Connection = list[bytes] | int


class Streams:
    def __init__(self) -> None:
        self.connections: list[Connection] = []
        self.paths: list[str] = []
        streams = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self) -> None:
                streams.paths.append(self.path)
                now = streams.connections.pop(0) if len(streams.connections) > 1 else streams.connections[0]
                if isinstance(now, int):
                    body = b'{"error": "refused"}'
                    self.send_response(now)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                for part in now:
                    if part == CUT:
                        self.close_connection = True
                        return
                    self.wfile.write(b"%x\r\n%s\r\n" % (len(part), part))
                    self.wfile.flush()
                self.wfile.write(b"0\r\n\r\n")

            def log_message(self, format: str, *args: object) -> None:
                pass

        class Server(ThreadingHTTPServer):
            def handle_error(self, request: object, client_address: object) -> None:
                pass  # the client went away, which some tests are about

        self.server = Server(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"


@pytest.fixture
def streams(monkeypatch: pytest.MonkeyPatch) -> Iterator[Streams]:
    s = Streams()
    threading.Thread(target=s.server.serve_forever, args=(0.02,), daemon=True).start()
    yield s
    s.server.shutdown()
    s.server.server_close()


def run_event(status: str = "RUNNING") -> bytes:
    return f"event: run\ndata: {json.dumps({**RUN, 'status': status})}\n\n".encode()


def output_event(offset: int, text: str, **more: Any) -> bytes:
    data = {"step": "s", "task_id": "t1", "attempt": 1, "offset": offset, "text": text, **more}
    return f"event: output\ndata: {json.dumps(data, ensure_ascii=False)}\n\n".encode()


def texts(events: list[Run | TaskOutput]) -> list[str]:
    return [e.text for e in events if isinstance(e, TaskOutput)]


Follow = Callable[..., list[Run | TaskOutput]]


@pytest.fixture
def follow(make_client: MakeClient, streams: Streams) -> Follow:
    def call(*connections: Connection, **options: Any) -> list[Run | TaskOutput]:
        streams.connections = list(connections)
        return list(make_client(streams.url).runs.follow("r1", **options))

    return call


def test_events_in_order(follow: Follow, streams: Streams) -> None:
    events = follow(
        [run_event(), output_event(0, "a"), b": still here\n\n", output_event(1, "b"), run_event("COMPLETED")]
    )
    assert [type(e) for e in events] == [Run, TaskOutput, TaskOutput, Run]
    last = events[-1]
    assert isinstance(last, Run)
    assert last.done
    assert streams.paths == ["/v1/workflows/r1/events?output=true"]


def test_without_output(follow: Follow, streams: Streams) -> None:
    follow([run_event("FAILED")], output=False)
    assert streams.paths == ["/v1/workflows/r1/events?output=false"]


def test_a_break_repeats_no_output(follow: Follow, streams: Streams) -> None:
    # "é" takes two bytes and "🚀" four. The second connection starts over
    # and cuts the text at another place than the first.
    first, second = "héllo ", "🚀 wörld"
    events = follow(
        [run_event(), output_event(0, first), output_event(7, "🚀 "), CUT],
        [run_event(), output_event(0, first + second), output_event(18, "!"), run_event("COMPLETED")],
    )
    assert texts(events) == ["héllo ", "🚀 ", "wörld", "!"]
    offsets = [e.offset for e in events if isinstance(e, TaskOutput)]
    assert offsets == [0, 7, 12, 18]
    assert len(streams.paths) == 2


def test_an_event_cut_in_the_middle_is_not_lost(follow: Follow) -> None:
    whole = output_event(0, "naïve")
    at = whole.index("ï".encode()) + 1  # in the middle of a character
    events = follow([run_event(), whole[:at], CUT], [run_event(), whole, run_event("COMPLETED")])
    assert texts(events) == ["naïve"]


def test_events_arrive_in_pieces(follow: Follow) -> None:
    stream = run_event() + output_event(0, "naïve") + run_event("COMPLETED")
    assert texts(follow([stream[i : i + 1] for i in range(len(stream))])) == ["naïve"]


def test_only_line_feeds_end_a_line(follow: Follow) -> None:
    # Python's splitlines, and httpx with it, would also split at these.
    odd = "a\x85b\u2028c"
    assert texts(follow([run_event(), output_event(0, odd), run_event("COMPLETED")])) == [odd]


def test_attempts_are_counted_apart(follow: Follow) -> None:
    events = follow(
        [run_event(), output_event(0, "one"), CUT],
        [
            run_event(),
            output_event(0, "one", attempt=2),
            output_event(0, "x", task_id="t2"),
            run_event("COMPLETED"),
        ],
    )
    assert texts(events) == ["one", "one", "x"]


def test_bytes_that_are_no_utf8(follow: Follow) -> None:
    # The task wrote b"\xffab" and then b"cd". The server sends U+FFFD, three
    # bytes, for the first one, but its offsets count what was written.
    events = follow(
        [run_event(), output_event(0, "\ufffdab"), output_event(3, "cd"), CUT],
        [run_event(), output_event(0, "\ufffdabcde"), run_event("COMPLETED")],
    )
    assert texts(events) == ["\ufffdab", "cd", "e"]


def test_the_server_may_end_the_stream_early(follow: Follow, streams: Streams) -> None:
    events = follow([run_event(), output_event(0, "a")], 503, [run_event(), run_event("COMPLETED")])
    assert texts(events) == ["a"]
    assert len(streams.paths) == 3


def test_a_refusal_ends_it(follow: Follow, streams: Streams) -> None:
    with pytest.raises(NotFoundError, match="refused"):
        follow(404)
    assert len(streams.paths) == 1


@pytest.mark.parametrize(("connection", "error"), [(503, APIError), ([], ConnectionFailedError)])
def test_it_gives_up(
    follow: Follow,
    streams: Streams,
    monkeypatch: pytest.MonkeyPatch,
    connection: Connection,
    error: type[Exception],
) -> None:
    monkeypatch.setattr(_wire, "FOLLOW_FAILURES", 1)
    with pytest.raises(error):
        follow(connection)
    assert len(streams.paths) == 2


def test_a_silent_connection_counts_as_broken(
    make_client: MakeClient, streams: Streams, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_wire, "FOLLOW_FAILURES", 0)
    monkeypatch.setattr(_wire, "FOLLOW_SILENCE", 0.1)
    release = threading.Event()

    class Slow(list[bytes]):
        def __iter__(self) -> Iterator[bytes]:
            yield run_event()
            release.wait(5)

    streams.connections = [Slow()]
    events = make_client(streams.url).runs.follow("r1")
    assert isinstance(next(events), Run)
    with pytest.raises(ConnectionFailedError, match="no answer"):
        next(events)
    release.set()


def test_stopping_early_closes_the_connection(make_client: MakeClient, streams: Streams) -> None:
    streams.connections = [[run_event(), output_event(0, "a"), run_event("COMPLETED")]]
    events = make_client(streams.url).runs.follow("r1")
    assert isinstance(next(events), Run)
    events.close()


def test_follow_logs(make_client: MakeClient, streams: Streams) -> None:
    text = "héllo 🚀\n".encode()
    streams.connections = [[text[:2], text[2:9], text[9:]]]
    assert "".join(make_client(streams.url).tasks.follow_logs("t1")) == "héllo 🚀\n"
    assert streams.paths == ["/v1/tasks/t1/logs?follow=true"]

    streams.connections = [[b"some", CUT]]
    logs = make_client(streams.url).tasks.follow_logs("t1")
    assert next(logs) == "some"
    with pytest.raises(ConnectionFailedError):
        next(logs)
