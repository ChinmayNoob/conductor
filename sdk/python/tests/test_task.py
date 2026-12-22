from __future__ import annotations

from pathlib import Path

import pytest

from conductor_client import NotATaskError, task


@pytest.fixture
def outputs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "outputs"
    path.touch()
    monkeypatch.setenv("CONDUCTOR_OUTPUT", str(path))
    return path


def test_inputs(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INPUT_ORDER_ID", "A1")
    monkeypatch.setenv("INPUT_EMPTY", "")
    monkeypatch.setenv("TOOL_ARGS", '{"n": 3}')
    assert task.input("order_id") == "A1"
    assert task.input("empty", "x") == ""
    assert task.input("missing", "x") == "x"
    assert task.tool_args() == {"n": 3}
    with pytest.raises(KeyError, match="INPUT_MISSING"):
        task.input("missing")


def test_the_key_is_the_same_for_every_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONDUCTOR_TASK_ID", "t1")
    monkeypatch.setenv("CONDUCTOR_ATTEMPT", "1")
    first = task.idempotency_key()
    monkeypatch.setenv("CONDUCTOR_ATTEMPT", "2")
    assert task.attempt() == 2
    assert task.idempotency_key() == first == task.task_id() == "t1"
    assert task.idempotency_key("refund") == "t1-refund"


def test_outputs(outputs: Path) -> None:
    task.output(text="é = 1", number=3, flag=True, nothing=None)
    task.output({"with-dash": [1, {"a": "ü"}]}, empty="")
    assert outputs.read_bytes().decode() == (
        'text=é = 1\nnumber=3\nflag=true\nnothing=null\nwith-dash=[1, {"a": "ü"}]\nempty=\n'
    )


@pytest.mark.parametrize("value", ["two\nlines", "end\r\n", "end\r", "nul\0"])
def test_what_a_line_cannot_carry_is_refused(outputs: Path, value: str) -> None:
    with pytest.raises(ValueError, match="json.dumps"):
        task.output(fine="1", bad=value)
    assert outputs.read_bytes() == b""
    task.output(bad=[value])  # as JSON it is one line


@pytest.mark.parametrize("key", ["", "1st", "a b", "a=b", "é", "a\n", "x" * 129])
def test_bad_names_are_refused(outputs: Path, key: str) -> None:
    with pytest.raises(ValueError, match="output name"):
        task.output({key: "1"})


def test_the_size_limit(outputs: Path) -> None:
    limit = 64 * 1024
    task.output(a="x" * (limit - 10))
    with pytest.raises(ValueError, match="65"):
        task.output(b="x" * 10)
    assert outputs.stat().st_size == limit - 7
    task.output(b="xxxx")
    assert outputs.stat().st_size == limit


def test_outside_a_task(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CONDUCTOR_TASK_ID", raising=False)
    monkeypatch.delenv("CONDUCTOR_OUTPUT", raising=False)
    with pytest.raises(NotATaskError, match="CONDUCTOR_TASK_ID"):
        task.idempotency_key()
    with pytest.raises(NotATaskError, match="CONDUCTOR_OUTPUT"):
        task.output(a=1)
