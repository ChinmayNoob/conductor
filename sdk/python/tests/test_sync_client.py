import importlib.util
from pathlib import Path


def test_the_sync_client_is_current() -> None:
    script = Path(__file__).parent.parent / "scripts" / "make_sync.py"
    spec = importlib.util.spec_from_file_location("make_sync", script)
    assert spec
    assert spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    made = module.make_sync(module.SOURCE.read_text(encoding="utf-8"))
    assert module.TARGET.read_text(encoding="utf-8") == made, "run: uv run scripts/make_sync.py"
