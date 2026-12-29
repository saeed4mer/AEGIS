"""Time native M6 recovery from simulated read outage with prepared M5 artifacts."""
from argparse import ArgumentParser
from datetime import UTC, datetime
import json
from pathlib import Path
from time import perf_counter

from lab.m4a_verify import resource_sample
from lab.m5_faults import RecoveryRun
from lab.m6_recovery import Run, immutable


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def smoke(operation, cut, expected):
    readback = operation.read_active()
    require(readback["manifest"]["verified_cut"] == cut, "Active read returned an unexpected cut")
    require({role: item["rows"] for role, item in readback["logical_history"]["records"].items()} == expected, "Active read returned unexpected physical counts")
    require(len(readback["latest_invoice_projection"]["headers"]) == (2 if cut == 2 else 3),
            "Active read returned unexpected invoice coverage")


def drill(source, workspace, objectives, rollback):
    result = {"objectives": objectives, "recovered": False, "unrecovered": True,
              "disruption_utc": datetime.now(UTC).isoformat(), "time_based_gap_seconds": None,
              "approval_mode": "scripted_lab_operator", "human_response_seconds": None}
    started = perf_counter()
    recovery = Run(source, workspace)
    destination = recovery.child("timed-drill.json")
    try:
        with recovery.session() as operation:
            result["restored_service_ready_seconds"] = perf_counter() - started
            phase = perf_counter()
            loaded = operation.plan("partial")
            plan, anchor, *_ = loaded
            require(plan["status"] == "EXECUTABLE", "Recovery plan refused")
            require(plan["starting_cut"] == 2 and plan["target_cut"] == 4, "Unexpected recovery interval")
            immutable(recovery.child(f"plan-{plan['plan_id']}.json"), plan)
            starting = operation.record(plan, "starting", anchor)
            result.update(initial_verified_cut=starting["selected_cut"], proven_source_head=plan["target_cut"],
                          initial_missing_transactions=plan["target_cut"] - starting["selected_cut"],
                          initial_assessment_and_plan_seconds=perf_counter() - phase)
        with recovery.session() as operation:
            phase = perf_counter()
            original = operation.approve(starting["report_id"], "M7 scripted lab operator")
            result["initial_approval_seconds"] = perf_counter() - phase
            smoke(operation, 2, {"headers": 2, "lines": 4, "tax": 2})
            result["first_verified_read_seconds"] = perf_counter() - started
        with recovery.session(writer=True) as operation:
            result["repaired_service_ready_seconds"] = perf_counter() - started
            phase = perf_counter()
            repaired = operation.execute(operation.load(plan["plan_id"]))
            result["execute_with_revalidation_seconds"] = perf_counter() - phase
            if repaired["verdict"] != "VERIFIED" and repaired.get("execution_error"):
                result["execution_refused"] = True
            require(repaired["verdict"] == "VERIFIED", "Independent repaired history verification refused")
            result.update(replay_execution_seconds=repaired["execution_seconds"],
                          post_replay_verification_seconds=repaired["verification_seconds"],
                          replay_table_commits=repaired["table_commits"],
                          post_replay_verified_cut=repaired["selected_cut"],
                          final_missing_transactions=plan["target_cut"] - repaired["selected_cut"])
            phase = perf_counter()
            active = operation.approve(repaired["report_id"], "M7 scripted lab operator")
            result["repaired_approval_seconds"] = perf_counter() - phase
            smoke(operation, 4, {"headers": 4, "lines": 9, "tax": 4})
            result.update(repaired_verified_read_seconds=perf_counter() - started, recovered=True, unrecovered=False)
            result["active_cuts"] = [original["verified_cut"], active["verified_cut"]]
            observed = [
                operation.repaired.load_table(pin["table"]).snapshot_by_id(int(pin["snapshot_id"])).timestamp_ms
                for pin in repaired["pins"].values()
            ]
            immutable(recovery.child("sink-observation.json"), {"report_id": repaired["report_id"],
                      "commit_timestamp_seconds": max(observed) / 1000})
            result["repaired_storage_working_set"] = resource_sample(operation.service["pid"])
            if rollback:
                previous = operation.rollback("M7 scripted lab operator")
                require(previous["manifest_id"] == original["manifest_id"], "Rollback changed the previous manifest")
                smoke(operation, 2, {"headers": 2, "lines": 4, "tax": 2})
                result["active_cuts"].append(previous["verified_cut"])
        result["total_including_shutdown_seconds"] = perf_counter() - started
        result["repaired_storage_bytes"] = sum(path.stat().st_size for path in
                                               (workspace / "warehouse" / "seaweed").rglob("*") if path.is_file())
        result["rto_met"] = result["first_verified_read_seconds"] <= objectives["rto_seconds"]
        result["rpo_met"] = result["final_missing_transactions"] <= objectives["rpo_committed_transactions"]
    except Exception as error:
        result["failure"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        immutable(destination, result)
    return result


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--m5-root", required=True)
    parser.add_argument("--m5-run-id", required=True)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--config", type=Path, default=Path("benchmarks/config.json"))
    parser.add_argument("--rollback", action="store_true")
    args = parser.parse_args()
    if args.workspace.exists():
        parser.error("Supply a fresh M6 workspace")
    objectives = json.loads(args.config.read_text(encoding="utf-8"))["native_objectives"]
    print(json.dumps(drill(RecoveryRun(args.m5_root, args.m5_run_id), args.workspace, objectives,
                           args.rollback), indent=2))


if __name__ == "__main__":
    main()
