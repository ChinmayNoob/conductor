"""An order, as an ordinary Python function that survives the process it runs in.

    pip install conductor-client        # or: uv run --project sdk/python ...
    export CONDUCTOR_URL=http://localhost:8081 CONDUCTOR_API_KEY=...
    python order_workflow.py            # runs orders until you stop it
    python order_workflow.py order 1007 # in another terminal: place one

Now kill the first one in the middle of an order, as hard as you like, and
start it again. The order goes on where it was: what is done isn't done again.
A second copy, started at any time, takes over even without that.

While the order waits for its approval, or sleeps, no process is needed:

    conductorctl workflow approve <run> approval

Reject it, or cancel the run, and what was reserved is put back.
"""

from __future__ import annotations

import logging
import os
import sys
import time

from conductor_client import App, Client, Context, current_step

app = App("shop")


@app.workflow("order")
def order(ctx: Context, order_id: str) -> dict[str, object]:
    """Pack an order, ask, ship it, and later ask how it was."""
    stock = ctx.run(reserve, order_id, undo=put_back)

    for parcel in stock["parcels"]:
        ctx.run(pack, parcel, retries=5)

    if not ctx.wait_for_approval(f"Ship order {order_id}?", timeout="1h"):
        raise RuntimeError("nobody approved it")  # so what was reserved is put back

    # Both at once, each in its own thread.
    label, invoice = ctx.gather(ctx.start(print_label, order_id), ctx.start(send_invoice, order_id))
    ctx.run(ship, label)

    ctx.sleep(os.environ.get("REVIEW_AFTER", "3 days"))
    ctx.run(ask_for_review, order_id)
    return {"shipped": label, "invoice": invoice}


# --- The steps: ordinary functions ---


def reserve(order_id: str) -> dict[str, list[str]]:
    work(f"reserving the goods of order {order_id}")
    return {"parcels": [f"{order_id}-{letter}" for letter in "ABC"]}


def put_back(stock: dict[str, list[str]]) -> None:
    work(f"putting back {', '.join(stock['parcels'])}")


def pack(parcel: str) -> None:
    work(f"packing parcel {parcel}")


def print_label(order_id: str) -> str:
    work("printing the label")
    return f"LABEL-{order_id}"


def send_invoice(order_id: str) -> str:
    # If the process dies right after the invoice went out, before that is
    # recorded, this function is called again. The key is the same then, and
    # tells the other side that it has this one already.
    work(f"sending the invoice, with the key {current_step().idempotency_key[-6:]}")
    return f"INV-{order_id}"


def ship(label: str) -> None:
    work(f"handing over {label}")


def ask_for_review(order_id: str) -> None:
    work(f"asking how order {order_id} was")


def work(what: str) -> None:
    print(f"  [{os.getpid()}] {what} ...", flush=True)
    time.sleep(float(os.environ.get("STEP_SECONDS", "2")))


if __name__ == "__main__":
    if sys.argv[1:2] == ["order"]:
        with Client() as client:
            run = client.runs.start("order", {"order_id": sys.argv[2]})
            print(f"order {sys.argv[2]} is run {run.id}")
    else:
        logging.basicConfig(level=logging.INFO, format="  %(message)s")
        logging.getLogger("httpx").setLevel(logging.WARNING)
        app.serve()
