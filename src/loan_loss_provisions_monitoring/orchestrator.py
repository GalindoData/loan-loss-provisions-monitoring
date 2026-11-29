"""Minimal Control-M-style orchestrator.

Runs the jobs defined in config/workflow.yaml for one cut-off date, in
dependency order. Each job gets a status (OK, NOTOK, WAITING) that is kept
in a state file per date, and every run writes its own log file.

Rerun behaviour: running again for the same date skips the jobs that are
already OK and resumes from the one that failed. Use --rerun-job to force
one job (and everything after it) to run again.
"""

import argparse
import json
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path

import yaml


def load_workflow(path: Path) -> dict:
    with path.open(encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_state(path: Path, job_names: list[str]) -> dict:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {name: "WAITING" for name in job_names}


def save_state(path: Path, state: dict) -> None:
    path.write_text(json.dumps(state, indent=2), encoding="utf-8")


def downstream_of(job_name: str, jobs: list[dict]) -> set[str]:
    """Return the job and every job that depends on it, directly or not."""
    result = {job_name}
    changed = True
    while changed:
        changed = False
        for job in jobs:
            if job["name"] not in result and result & set(job["depends_on"]):
                result.add(job["name"])
                changed = True
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the provisions job flow for one cut-off date.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--workflow", type=Path, default=Path("config/workflow.yaml"))
    parser.add_argument("--log-dir", type=Path, default=Path("logs"))
    parser.add_argument("--rerun-job", help="Force this job and its successors to run again")
    parser.add_argument("--status", action="store_true", help="Only show the status of each job")
    args = parser.parse_args()

    workflow = load_workflow(args.workflow)
    jobs = workflow["jobs"]
    job_names = [job["name"] for job in jobs]

    args.log_dir.mkdir(parents=True, exist_ok=True)
    state_path = args.log_dir / f"state_{args.date:%Y%m%d}.json"
    state = load_state(state_path, job_names)

    if args.status:
        for name in job_names:
            print(f"{name:20} {state.get(name, 'WAITING')}")
        return 0

    if args.rerun_job:
        if args.rerun_job not in job_names:
            print(f"ERROR: unknown job {args.rerun_job}", file=sys.stderr)
            return 2
        for name in downstream_of(args.rerun_job, jobs):
            state[name] = "WAITING"

    run_id = datetime.now().strftime("%Y%m%d_%H%M%S_%f")[:-3]  # milliseconds, unique per run
    log_path = args.log_dir / f"run_{args.date:%Y%m%d}_{run_id}.log"

    with log_path.open("w", encoding="utf-8") as log:

        def write(message: str) -> None:
            line = f"{datetime.now():%Y-%m-%d %H:%M:%S} | {message}"
            print(line)
            log.write(line + "\n")
            log.flush()

        write(f"START workflow={workflow['name']} date={args.date} run_id={run_id}")

        for job in jobs:
            name = job["name"]
            if state.get(name) == "OK":
                write(f"SKIP  {name} (already OK)")
                continue
            blocked = [dep for dep in job["depends_on"] if state.get(dep) != "OK"]
            if blocked:
                write(f"HOLD  {name} (waiting for {', '.join(blocked)})")
                continue

            write(f"RUN   {name}")
            started = datetime.now()
            result = subprocess.run(
                [sys.executable, "-m", job["module"], "--date", args.date.isoformat()],
                capture_output=True,
                text=True,
            )
            seconds = (datetime.now() - started).total_seconds()
            log.write(f"----- {name} stdout -----\n{result.stdout}")
            log.write(f"----- {name} stderr -----\n{result.stderr}")

            state[name] = "OK" if result.returncode == 0 else "NOTOK"
            save_state(state_path, state)
            write(f"END   {name} status={state[name]} exit_code={result.returncode} duration={seconds:.1f}s")

        failed = [name for name in job_names if state.get(name) != "OK"]
        if failed:
            write(f"FINISH status=NOTOK pending={', '.join(failed)} log={log_path}")
            return 1
        write(f"FINISH status=OK log={log_path}")
        return 0


if __name__ == "__main__":
    sys.exit(main())
