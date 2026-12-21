"""Guard the distributable product against historical article labels.

Numbered SDA article labels are editorial milestones, not runtime identifiers.  The
deployment target is intentionally excluded: the numbered isolation target remains the isolated
Databricks boundary until its resources can be migrated safely.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PRODUCT_ROOTS = (
    "src",
    "tests",
    "scripts",
    "notebooks",
    ".github",
    "README.md",
    "pyproject.toml",
    "databricks.yml",
    "bundle/resources.yml",
)
PATTERN = re.compile(
    r"(?i)\bsda(?:[-_ ]?)(?:0[1-9]|1[0-9]|20)\b"
)


def _product_files() -> list[Path]:
    files: list[Path] = []
    for relative in PRODUCT_ROOTS:
        path = ROOT / relative
        if path.is_file():
            files.append(path)
        elif path.is_dir():
            files.extend(
                p
                for p in path.rglob("*")
                if (
                    p.is_file()
                    and "__pycache__" not in p.parts
                    and p.suffix not in {".pyc", ".pyo"}
                    and not any(part.endswith(".egg-info") for part in p.parts)
                )
            )
    return files


def test_distributable_product_has_no_editorial_iteration_labels() -> None:
    findings: list[str] = []
    for path in _product_files():
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for line_number, line in enumerate(text.splitlines(), start=1):
            if PATTERN.search(line):
                findings.append(f"{path.relative_to(ROOT)}:{line_number}: {line.strip()}")
    assert not findings, "historical SDA iteration label found in product:\n" + "\n".join(findings)
