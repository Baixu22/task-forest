"""Keep every regression on the checkout and an isolated workflow registry."""
import atexit
import json
import os
from pathlib import Path
import tempfile

ROOT = Path(__file__).resolve().parents[1]
_registry = tempfile.TemporaryDirectory(prefix="task-forest-test-registry-")
atexit.register(_registry.cleanup)
path = Path(_registry.name) / "workflows.json"
path.write_text(json.dumps({"schemaVersion": 1, "routes": []}), encoding="utf-8")
os.environ["TASK_FOREST_WORKFLOW_REGISTRY"] = str(path)
os.environ["TASK_FOREST_TEST_SKILL"] = str(ROOT / "skills/task-forest")
os.environ["TASK_FOREST_DISABLE_GLOBAL_REGISTRY"] = "1"
os.environ["PYTHONUTF8"] = "1"
