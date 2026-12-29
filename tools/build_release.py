"""Build a deterministic installable skill archive and SHA-256 checksum."""
import argparse
import hashlib
from pathlib import Path
import zipfile

ROOT = Path(__file__).resolve().parents[1]


def build(output):
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    version = (ROOT / "VERSION").read_text().strip()
    archive = output / ("task-forest-" + version + ".zip")
    skill = ROOT / "skills/task-forest"
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
        for path in sorted(skill.rglob("*"), key=lambda item: item.relative_to(skill).as_posix()):
            if not path.is_file() or "__pycache__" in path.parts or path.suffix == ".pyc":
                continue
            info = zipfile.ZipInfo("task-forest/" + path.relative_to(skill).as_posix(), (2026, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            bundle.writestr(info, path.read_bytes())
    checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
    checksum_file = output / (archive.name + ".sha256")
    checksum_file.write_text(checksum + "  " + archive.name + "\n", encoding="utf-8")
    return archive, checksum_file


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "dist")
    archive, checksum = build(parser.parse_args().output)
    print(archive)
    print(checksum)
