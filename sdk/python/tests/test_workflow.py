from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

import pytest

from conductor_client import Step, Workflow, item, item_field, item_index, run_id
from conductor_client.workflow import dumps


def steps(wf: Workflow) -> dict[str, dict[str, Any]]:
    return {s["name"]: s for s in wf.to_dict()["steps"]}


def test_a_definition() -> None:
    wf = Workflow("refund", description="Refunds.", defaults={"retries": 0, "timeout": timedelta(minutes=2)})
    customer = wf.input("customer", required=True, description="Who")
    limit = wf.input("limit", default=100)
    look_up = wf.shell("look_up", "./look_up.sh", env={"CUSTOMER": customer})
    assess = wf.llm("assess", f"Up to {limit}? {look_up['orders']}", temperature=0)
    ok = wf.approval("ok", f"Pay {assess['amount']}?", timeout="1h")
    wf.shell("pay", "./pay.sh", env={"AMOUNT": assess["amount"]}, after=ok, compensate="./undo.sh")

    assert wf.to_dict() == {
        "name": "refund",
        "description": "Refunds.",
        "defaults": {"retries": 0, "timeout": 120.0},
        "inputs": {"customer": {"required": True, "description": "Who"}, "limit": {"default": "100"}},
        "steps": [
            {"name": "look_up", "run": "./look_up.sh", "env": {"CUSTOMER": "${{ inputs.customer }}"}},
            {
                "name": "assess",
                "depends_on": ["look_up"],
                "llm": {
                    "prompt": "Up to ${{ inputs.limit }}? ${{ steps.look_up.outputs.orders }}",
                    "temperature": 0,
                },
            },
            {
                "name": "ok",
                "depends_on": ["assess"],
                "approval": {"message": "Pay ${{ steps.assess.outputs.amount }}?", "timeout": "1h"},
            },
            {
                "name": "pay",
                "depends_on": ["ok"],  # and through it on assess
                "run": "./pay.sh",
                "env": {"AMOUNT": "${{ steps.assess.outputs.amount }}"},
                "compensate": "./undo.sh",
            },
        ],
    }


def test_references_are_found_wherever_they_stand() -> None:
    wf = Workflow("w")
    a, b, c, d = (wf.shell(name, "true") for name in "abcd")
    wf.http("in_http", "http://x", headers={"X": a["k"]}, body=b["k"])
    wf.mcp("in_mcp", "t", url="http://x", arguments={"list": [{"deep": c["k"]}]})
    wf.shell("in_for_each", "true", for_each=d["k"])
    wf.shell("in_list", "true", for_each=["x", a["k"]])
    wf.shell("in_undo", "true", compensate={"http": {"url": f"http://x/{b['k']}"}})
    found = {name: s.get("depends_on") for name, s in steps(wf).items() if name.startswith("in_")}
    assert found == {
        "in_http": ["a", "b"],
        "in_mcp": ["c"],
        "in_for_each": ["d"],
        "in_list": ["a"],
        "in_undo": ["b"],
    }


def test_after() -> None:
    wf = Workflow("w")
    a, b = wf.shell("a", "true"), wf.shell("b", "true")
    wf.shell("one", "true", after=a)
    wf.shell("name", "true", after="a")
    wf.shell("several", "true", after=[b, "a"], env={"X": a["k"]})
    wf.signal("wait", timeout=5, after=[a, b])
    with pytest.raises(TypeError, match="after takes steps"):
        wf.shell("wrong", "true", after=3)
    found = steps(wf)
    assert found["one"]["depends_on"] == found["name"]["depends_on"] == ["a"]
    assert found["several"]["depends_on"] == ["b", "a"]
    assert found["wait"] == {
        "name": "wait",
        "depends_on": ["a", "b"],
        "signal": {"name": "wait", "timeout": 5},
    }


def test_an_undo_with_the_steps_own_output() -> None:
    wf = Workflow("w")
    charge = wf.shell("charge", "true")
    charge.compensate({"http": {"method": "DELETE", "url": f"http://pay/{charge['id']}"}})
    assert steps(wf)["charge"] == {
        "name": "charge",
        "run": "true",
        "compensate": {"http": {"method": "DELETE", "url": "http://pay/${{ steps.charge.outputs.id }}"}},
    }


def test_steps_that_wait_for_each_other_are_left_to_the_server() -> None:
    wf = Workflow("w")
    a = wf.shell("a", "true", after="b")
    wf.shell("b", "true", after=a)
    wf.shell("c", "true", env={"X": a["k"], "Y": "${{ steps.unknown.outputs.k }}"})
    assert steps(wf)["a"]["depends_on"] == ["b"]
    assert steps(wf)["b"]["depends_on"] == ["a"]
    assert steps(wf)["c"]["depends_on"] == ["a", "unknown"]


def test_data_with_null_is_kept() -> None:
    wf = Workflow("w")
    wf.mcp("m", "t", url="http://x", arguments={"a": None}, for_each=[{"b": None}])
    assert steps(wf)["m"]["mcp"]["arguments"] == {"a": None}
    assert steps(wf)["m"]["for_each"] == [{"b": None}]


def test_an_approval_without_settings_says_its_type() -> None:
    wf = Workflow("w")
    wf.approval("ok")
    assert wf.to_dict()["steps"] == [{"name": "ok", "type": "approval"}]


def test_references() -> None:
    assert (run_id, item, item_index) == ("${{ workflow.id }}", "${{ item }}", "${{ item_index }}")
    assert item_field("owner.id") == "${{ item.owner.id }}"


def test_mistakes_with_steps_are_errors() -> None:
    step = Step("a", {})
    with pytest.raises(TypeError, match=r'a\["text"\]'):
        f"{step}"  # noqa: B018
    with pytest.raises(TypeError):
        list(step)  # type: ignore[call-overload]


def test_json_that_yaml_reads_the_same_way() -> None:
    text = '🚀 é \u2028 \x85 \x7f \ufeff \t "'
    out = dumps({"a": text})
    assert json.loads(out) == {"a": text}
    assert "🚀 é" in out
    assert not set(out) & {"\u2028", "\x85", "\x7f", "\ufeff"}
    with pytest.raises(ValueError, match="JSON compliant"):
        dumps({"a": float("nan")})
