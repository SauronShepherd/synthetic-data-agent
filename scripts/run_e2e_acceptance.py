"""Run the isolated Databricks acceptance chain and persist run evidence.

This is an orchestration harness, not a replacement for the individual jobs. It
passes one unique fixture suffix through every compatible bundle job and writes
the CLI run URLs and outputs to a local evidence file without credentials.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path


JOBS = (
    "uc_fixture",
    "uc_metadata_reader",
    "table_profiler",
    "relationship_detector",
    "analyze_scope",
    "pattern_detector",
    "relational_generator",
    "relational_error_smoke",
    "topology_generator",
    "deterministic_stream_generator",
    "noise_generator",
    "quality_validator",
    "privacy_validator",
    "semantic_surface",
    "semantic_query",
)


def run_job(job: str, *, profile: str, target: str, suffix: str) -> dict[str, object]:
    command = ["databricks", "bundle", "run", job, "-t", target, "--profile", profile]
    if job == "uc_fixture":
        command.append(f"--params=suffix={suffix},mode=create")
    completed = subprocess.run(command, capture_output=True, text=True, check=False)
    return {
        "job": job,
        "returncode": completed.returncode,
        "stdout": completed.stdout[-12000:],
        "stderr": completed.stderr[-4000:],
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", default="sda")
    parser.add_argument("--target", default="sda15")
    parser.add_argument("--suffix", default="")
    parser.add_argument("--evidence-dir", type=Path, default=Path(".tmp/e2e-evidence"))
    args = parser.parse_args()
    suffix = args.suffix or f"acceptance_{uuid.uuid4().hex[:12]}"
    results = [run_job(job, profile=args.profile, target=args.target, suffix=suffix) for job in JOBS]
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    evidence = {
        "run_id": suffix,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "profile": args.profile,
        "target": args.target,
        "jobs": results,
        "success": all(result["returncode"] == 0 for result in results),
    }
    path = args.evidence_dir / f"{suffix}.json"
    path.write_text(json.dumps(evidence, indent=2, sort_keys=True), encoding="utf-8")
    print(json.dumps({"evidence": str(path), "run_id": suffix, "success": evidence["success"]}))
    if not evidence["success"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
