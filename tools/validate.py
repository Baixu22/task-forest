"""Check the distribution's metadata, Python syntax, and bundled skill links."""
import ast
from pathlib import Path
import re

import yaml

ROOT = Path(__file__).resolve().parents[1]
SKILL = ROOT / "skills/task-forest"


def validate():
    text = (SKILL / "SKILL.md").read_text(encoding="utf-8")
    metadata = yaml.safe_load(text.split("---", 2)[1])
    assert metadata["name"] == "task-forest"
    assert isinstance(metadata["description"], str) and metadata["description"].strip()
    interface = yaml.safe_load((SKILL / "agents/openai.yaml").read_text())["interface"]
    assert 25 <= len(interface["short_description"]) <= 64
    assert "$task-forest" in interface["default_prompt"]
    for path in [*ROOT.glob("tools/*.py"), *ROOT.glob("tests/*.py"), *SKILL.glob("scripts/*.py")]:
        ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
    for path in [SKILL / "SKILL.md", *SKILL.rglob("references/*.md")]:
        for link in re.findall(r"\]\(([^)]+)\)", path.read_text(encoding="utf-8")):
            if "://" not in link and not link.startswith("#"):
                assert (path.parent / link.split("#")[0]).is_file(), (path, link)
    for path in ROOT.glob(".github/workflows/*.yml"):
        yaml.safe_load(path.read_text(encoding="utf-8"))
    print("Distribution metadata, Python syntax, skill references, and workflow YAML passed.")


if __name__ == "__main__":
    validate()
