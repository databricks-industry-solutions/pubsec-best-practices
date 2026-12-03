"""Summarize the latest runtime_matrix run for a bundle target.

  python3 testing/summarize_run.py <bundle-target> <release_id>   (from the accelerator folder)

One line per executed task attempt: arch, verify result, release, whether
public PyPI was reachable. A task that SUCCEEDED but printed no RESULT is
flagged: on some workspaces serverless notebook jobs silently skip cells.
Exit 1 if any final attempt failed, any task lacks a result, or a first
attempt failed (retries hide arch problems -- see README).
"""

import json
import pathlib
import subprocess
import sys

target, release_id = sys.argv[1:3]


def cli(*args):
    out = subprocess.run(
        ["databricks", *args, "-o", "json"], capture_output=True, text=True, check=True
    ).stdout
    return json.loads(out)


def job_id_for(target):
    # Local deploy state first: `bundle summary` refuses to run when a CLI
    # profile's workspace_id doesn't match the host.
    state = pathlib.Path(f".databricks/bundle/{target}/resources.json")
    if state.exists():
        return json.loads(state.read_text())["state"]["resources.jobs.runtime_matrix"]["__id__"]
    summary = cli("bundle", "summary", "-t", target, "--var", f"release_id={release_id}")
    return summary["resources"]["jobs"]["runtime_matrix"]["id"]


job_id = job_id_for(target)
runs = cli("jobs", "list-runs", "--job-id", str(job_id), "--limit", "1")
runs = runs if isinstance(runs, list) else runs.get("runs", [])
run = cli("jobs", "get-run", str(runs[0]["run_id"]))
print(f"target={target} job={job_id} run={run['run_id']} state={run['state'].get('result_state')}")

bad = False
for t in sorted(run["tasks"], key=lambda t: (t["task_key"], t.get("attempt_number", 0))):
    st = t["state"].get("result_state")
    if st == "DISABLED" or t["task_key"].startswith("debug_"):  # diagnostics print DIAG, not RESULT
        continue
    out = cli("jobs", "get-run-output", str(t["run_id"]))
    res = None
    lines = [line for line in (out.get("logs") or "").splitlines() if line.startswith("RESULT=")]
    if lines:
        res = json.loads(lines[-1][len("RESULT=") :])
    elif (out.get("notebook_output") or {}).get("result"):
        res = json.loads(out["notebook_output"]["result"])
    attempt = t.get("attempt_number", 0)
    if res:
        info = (
            f"{res['machine']:<8} ok={res['ok']} "
            f"release={(res.get('release') or {}).get('release_id', 'UNVERIFIED')} "
            f"pypi_reachable={res['public_pypi_reachable']['pypi.org']}"
        )
        if res["failures"]:
            info += f" failures={res['failures']}"
    else:
        info = "NO RESULT " + (out.get("error") or t["state"].get("state_message") or "")[
            :160
        ].replace("\n", " ")
    print(f"  {t['task_key']:<38} attempt={attempt} {st:<8} {info}")
    if st == "SUCCESS" and not res:
        bad = True  # succeeded without running the verify cell: skipped cells
    if st != "SUCCESS":
        bad = True  # includes failed first attempts later rescued by a retry
sys.exit(1 if bad else 0)
