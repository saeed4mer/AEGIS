"""Plan, replay, verify and publish an isolated AEGIS read-only recovery target."""

import argparse
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from pathlib import Path
import re
from time import monotonic

from aegis.history import TABLES
from aegis.m2.exporter import export_lock, publish_file
from aegis.m2.store import EvidenceStore, Identity, json_bytes, parse_json
from aegis.recovery import assess, digest, evaluate_restored, validate_mapping
from aegis.replay import Replay, content
from aegis.replay_ledger import open_ledger
from aegis.replay_plan import VerifiedStart, build_plan
from lab.m4a_services import REPO, LakehouseInstance, catalog, lakehouse, verification_keys
from lab.m4a_verify import resource_sample
from lab.m4b_stream import read
from lab.m5_demo import isolation_evidence
from lab.m5_faults import RecoveryRun, SCENARIOS


def immutable(path, value):
    publish_file(path, json_bytes(value))


class Run:
    def __init__(self, source, root):
        self.source = source
        self.root = root.absolute()
        if (self.root.parent != REPO / "runs" or self.root.resolve() != self.root
                or not re.fullmatch(r"m6-[a-z0-9-]+", self.root.name)):
            raise ValueError("Use a direct runs/m6-<name> directory inside the repository")
        token = digest({"source": source.run_id, "workspace": self.root.name})[:32]
        self.instance = LakehouseInstance((f"aegis-m6-{token}",), 8000)
        self.destination = {"warehouse": f"s3://{self.instance.buckets[0]}", "catalog": self.instance.rest}
        self.warehouse_path = self.child("warehouse")
        self.root.mkdir(exist_ok=True)
        immutable(self.child("workspace.json"), {"m5_run": source.run_id, "m5_root": str(source.root),
                                                 "destination": self.destination})

    def child(self, *parts):
        result = self.root.joinpath(*parts)
        if result.resolve() != result or not result.is_relative_to(self.root):
            raise ValueError("Recovery artifacts must stay inside the workspace")
        return result

    @contextmanager
    def session(self, *, writer=False, inspect_repair=False):
        with export_lock(self.child(".recovery.lock")), open_ledger(self.child("replay.sqlite")) as ledger, ExitStack() as stack:
            source_dir = self.source.child("recovery-warehouse")
            if not (source_dir / "credentials.json").is_file():
                raise ValueError("The original M5 recovery warehouse is absent")
            keys, _ = stack.enter_context(lakehouse(source_dir, self.source.instance, verification=True))
            original = catalog(keys, self.source.warehouse, self.source.instance)
            prepared = read(self.source.child("prepared.json"))
            isolation = isolation_evidence(self.source, original, keys, read(self.source.child("outage.json")),
                                           prepared["namespaces"])
            if not isolation["passed"]:
                raise ValueError("M5 isolation checks failed")
            repaired, service = None, None
            if writer or (inspect_repair and self.warehouse_path.is_dir()):
                keys, service = stack.enter_context(lakehouse(self.warehouse_path, self.instance,
                                                             verification=not writer, replay=writer))
                repaired = catalog(keys, self.destination["warehouse"], self.instance)
            yield Operation(self, ledger, original, prepared, repaired, service, isolation)


class Operation:
    def __init__(self, run, ledger, original, prepared, repaired, service, isolation):
        self.run, self.ledger, self.original, self.prepared, self.repaired = run, ledger, original, prepared, repaired
        self.service = service
        self.isolation = isolation

    def plan(self, scenario):
        scope = self.run.source
        scope.bundle(scenario)
        source, capture, assessment = (read(scope.child("bundles", scenario, name))
                                       for name in ("input.json", "capture.json", "assessment.json"))
        if (source["scenario"] != scenario or source["recovery_run_id"] != scope.run_id
                or digest(source) != self.prepared["bundle_sha256"][scenario]
                or digest(capture) != source["capture_sha256"] or assessment["scenario"] != scenario
                or assessment["repair_advice"]["source_head"] != source["source_head"]):
            raise ValueError("Assessment, capture or source inventory does not match the sealed M5 bundle")
        store = EvidenceStore(scope.child("bundles", scenario, "evidence"), Identity(**source["source_run"]))
        winners = []

        def evaluate(candidate):
            evaluation, projection = evaluate_restored(self.original, scope.warehouse, scope.instance.s3,
                                                        scope.run_id, store, capture, candidate)
            if evaluation.verdict == "VERIFIED":
                winners.append(VerifiedStart(candidate, evaluation.to_dict(), projection))
            return evaluation, projection

        fresh = assess(scope.run_id, scenario, source["candidates"], evaluate, store, capture,
                       source["source_head"], self.isolation)
        if (fresh["verdict"] != "VERIFIED" or len(winners) != 1
                or sum(c["through"] == fresh["selected_cut"] for c in source["candidates"]) != 1):
            raise ValueError("The M5 assessment has no unique verified starting cut")
        winner, = winners
        starting = winner.candidate
        cut = starting["through"]
        fresh["independent_evidence"].update(source_head_basis=source["source_head_basis"], capture_error=None)
        for field in ("schema_version", "scenario", "source_run", "recovery_run_id", "verdict", "release_status",
                      "search_note", "inventory", "selected_cut", "selected", "latest_invoice_projection",
                      "repair_advice", "independent_evidence"):
            if json_bytes(fresh[field]) != json_bytes(assessment.get(field)):
                raise ValueError(f"M5 assessment disagrees with fresh verification: {field}")
        # Error strings for an unavailable object can vary between reopens.
        def outcomes(report):
            return [(item["version"], item["snapshots"], item["verdict"]) for item in report["candidates"]]

        if (assessment["primary_outage"].get("passed") is not True
                or digest(outcomes(assessment)) != digest(outcomes(fresh))
                or digest(assessment["candidates"][-1]) != digest(winner.evaluation)
                or digest(assessment["observed_mix"]) != digest(assessment["candidates"][0])):
            raise ValueError("The M5 candidate history disagrees with the verified selection")
        evidence_refs = []
        for manifest in sorted(store.root.glob("manifest-*.json")):
            evidence_refs.append({"manifest": manifest.name, "sha256": sha256(manifest.read_bytes()).hexdigest()})
        plan = build_plan(source=source, assessment=assessment, winner=winner, capture=capture, store=store,
                          evidence_refs=evidence_refs, destination=self.run.destination, scenario=scenario)
        rows, schemas = {}, {}
        for role in TABLES:
            pin, table = validate_mapping(self.original, scope.warehouse, scope.instance.s3, scope.run_id, store,
                                          capture, starting["tables"][role], role)
            schema = table.schemas()[pin.schema_id]
            if table.properties["aegis.history.contract-version"] != "1":
                raise ValueError("The recovery writer supports version 1 starting tables")
            schemas[role] = schema
            rows[role] = table.scan(snapshot_id=int(pin.snapshot_id)).to_arrow().to_pylist()
            if any(row["seq"] > cut or row["source_id"] != store.identity.source_id
                   or row["run_id"] != store.identity.run_id for row in rows[role]):
                raise ValueError("The starting table contains rows outside the exact verified prefix")
        anchor = {"assessment": winner.evaluation, "verdict": "VERIFIED", "selected_cut": cut,
                  "pins": plan["starting_snapshots"], "warehouse": scope.warehouse, "catalog": scope.instance.rest,
                  "namespace": starting["namespace"], "logical_history": content(rows, schemas),
                  "latest_invoice_projection": winner.projection}
        return plan, anchor, rows, schemas, store, capture

    def load(self, plan_id):
        if not re.fullmatch(r"[0-9a-f]{64}", plan_id):
            raise ValueError("Supply an exact plan ID")
        saved = parse_json(self.run.child(f"plan-{plan_id}.json").read_bytes())
        fresh = self.plan(saved["scenario"])
        plan = fresh[0]
        if plan_id != plan["plan_id"] or json_bytes(saved) != json_bytes(plan) or plan["status"] != "EXECUTABLE":
            raise ValueError("Plan is stale, modified or lacks complete retained proof")
        return fresh

    def writer(self, plan, rows, schemas, store, capture):
        return Replay(self.repaired, self.run.instance.s3, plan, rows, schemas, store, capture)

    def verify_repair(self, plan, rows, schemas, store, capture):
        keys = verification_keys(self.run.warehouse_path)
        client = catalog(keys, self.run.destination["warehouse"], self.run.instance)
        return Replay(client, self.run.instance.s3, plan, rows, schemas, store, capture).verify()

    def record(self, plan, kind, result):
        if kind not in ("starting", "repaired") or plan["status"] != "EXECUTABLE":
            raise ValueError("A recovery report requires an executable plan")
        if kind == "starting":
            expected, anchor, *_ = self.load(plan["plan_id"])
            if json_bytes(plan) != json_bytes(expected) or json_bytes(result) != json_bytes(anchor):
                raise ValueError("The starting report does not match the verified anchor")
        report = self.ledger.record_report({"schema_version": 1, "plan_id": plan["plan_id"], "kind": kind,
            "source_run": plan["source_run"], "recovery_run_id": plan["recovery_run_id"], "release_status": "HELD",
            "starting_cut": plan["starting_cut"],
            "evidence": plan["independent_evidence"], "provenance": plan["provenance"], **result})
        immutable(self.run.child(f"report-{report['report_id']}.json"), report)
        return report

    def execute(self, loaded, *, after_commit=None):
        plan, _, rows, schemas, store, capture = self.load(loaded[0]["plan_id"])
        if json_bytes(plan) != json_bytes(loaded[0]):
            raise ValueError("Execution requires the exact loaded plan")
        replay = self.writer(plan, rows, schemas, store, capture)
        attempt = self.ledger.begin(plan["plan_id"])
        started = monotonic()
        try:
            writes = replay.execute(self.ledger, attempt, after_commit=after_commit)
        except (Exception, KeyboardInterrupt) as defect:
            self.ledger.finish(attempt, "UNCERTAIN", str(defect) or type(defect).__name__)
            observed = self.verify_repair(plan, rows, schemas, store, capture)
            return self.record(plan, "repaired", {**observed, "verdict": "UNVERIFIABLE", "selected_cut": None,
                               "attempt": attempt,
                               "execution_error": str(defect) or type(defect).__name__})
        result = self.verify_repair(plan, rows, schemas, store, capture)
        verified = result["verdict"] == "VERIFIED"
        self.ledger.finish(attempt, "VERIFIED" if verified else "REFUSED", None if verified else str(result["assessment"]))
        return self.record(plan, "repaired", {**result, **writes, "attempt": attempt,
                           "execution_seconds": monotonic() - started,
                           "recovery_storage_process": resource_sample(self.service["pid"])})

    def validate_report(self, report_id, *, latest):
        report = self.ledger.report(report_id)
        plan, anchor, rows, schemas, store, capture = self.load(report["plan_id"])
        kind = report["kind"]
        if (kind not in ("starting", "repaired") or report["verdict"] != "VERIFIED"
                or report["schema_version"] != 1 or report["release_status"] != "HELD"
                or report["starting_cut"] != plan["starting_cut"]
                or report["selected_cut"] != plan["starting_cut" if kind == "starting" else "target_cut"]
                or (kind == "repaired" and report["target_cut"] != plan["target_cut"])
                or report["source_run"] != plan["source_run"] or report["recovery_run_id"] != plan["recovery_run_id"]
                or report["evidence"] != plan["independent_evidence"] or report["provenance"] != plan["provenance"]
                or latest and self.ledger.latest_report(plan["plan_id"], kind) != report_id):
            raise ValueError("Report is stale, mismatched or unverified")
        fresh = anchor if kind == "starting" else self.verify_repair(plan, rows, schemas, store, capture)
        for key in ("verdict", "selected_cut", "pins", "warehouse", "catalog", "namespace", "assessment",
                    "logical_history", "latest_invoice_projection"):
            if json_bytes(fresh[key]) != json_bytes(report[key]):
                raise ValueError(f"The current recovery proof differs from the report: {key}")
        return report

    @staticmethod
    def manifest_for(report, operator):
        if not isinstance(operator, str) or not operator.strip():
            raise ValueError("Provide an operator identity")
        manifest = {"schema_version": 2, "mode": "read-only", "approval_status": "APPROVED", "operator": operator,
                    "report_id": report["report_id"], "source_run": report["source_run"],
                    "recovery_run_id": report["recovery_run_id"], "verified_cut": report["selected_cut"],
                    "warehouse": report["warehouse"], "catalog": report["catalog"], "namespace": report["namespace"],
                    "tables": {role: {key: pin[key] for key in ("table", "table_uuid", "snapshot_id", "schema_id")}
                               for role, pin in report["pins"].items()},
                    "evidence": report["evidence"], "provenance": report["provenance"]}
        return {**manifest, "manifest_id": digest(manifest)}

    def checked_manifest(self, manifest):
        report = self.validate_report(manifest["report_id"], latest=False)
        expected = self.manifest_for(report, manifest["operator"])
        if json_bytes(expected) != json_bytes(manifest):
            raise ValueError("The manifest does not designate the revalidated report")
        return report

    def approve(self, report_id, operator):
        report = self.validate_report(report_id, latest=True)
        active = self.ledger.active()
        if active:
            active = active["manifest"]
            if (active["source_run"] != report["source_run"]
                    or active.get("recovery_run_id") != report["recovery_run_id"]
                    or active["verified_cut"] > report["selected_cut"]):
                raise ValueError("The report is for another source/run or an older cut")
            if active["report_id"] == report_id:
                raise ValueError("This report is already active")
        manifest = self.manifest_for(report, operator)
        self.ledger.activate(manifest, operator, "approve")
        return manifest

    def rollback(self, operator):
        active = self.ledger.active()
        if not active or not active["previous_manifest_id"]:
            raise ValueError("There is no prior approved manifest to restore")
        previous = self.ledger.manifest(active["previous_manifest_id"])
        self.checked_manifest(previous)
        self.ledger.activate(previous, operator, "rollback")
        return previous

    def read_active(self):
        active = self.ledger.active()
        if not active:
            raise ValueError("There is no approved read-only target")
        manifest = active["manifest"]
        report = self.checked_manifest(manifest)
        return {**active, "latest_invoice_projection": report["latest_invoice_projection"],
                "logical_history": report["logical_history"]}


def interrupt_at(seq):
    def stop(unit, role):
        if unit.seq == seq and unit.revision_id and role == "headers":
            raise RuntimeError(f"Controlled interruption after sequence {seq} headers committed, before ledger update")
    return stop


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--m5-root", required=True)
    parser.add_argument("--m5-run-id", required=True)
    parser.add_argument("--workspace", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    plan_parser = commands.add_parser("plan")
    plan_parser.add_argument("--dry-run", required=True, action="store_true")
    plan_parser.add_argument("--scenario", choices=SCENARIOS, default="partial")
    for command in ("anchor", "execute", "verify"):
        action = commands.add_parser(command)
        action.add_argument("--plan-id", required=True)
        if command == "execute":
            action.add_argument("--interrupt-after-header", type=int)
    approval = commands.add_parser("approve")
    approval.add_argument("--report-id", required=True)
    approval.add_argument("--operator", required=True)
    commands.add_parser("rollback").add_argument("--operator", required=True)
    commands.add_parser("active")
    commands.add_parser("read-active")
    args = parser.parse_args()
    try:
        run = Run(RecoveryRun(args.m5_root, args.m5_run_id), args.workspace)
        if args.command == "active":
            with open_ledger(run.child("replay.sqlite")) as ledger:
                value = ledger.active()
        else:
            with run.session(writer=args.command == "execute",
                             inspect_repair=args.command in ("verify", "approve", "rollback", "read-active")) as operation:
                match args.command:
                    case "plan":
                        value, *_ = operation.plan(args.scenario)
                        immutable(run.child(f"plan-{value['plan_id']}.json"), value)
                    case "anchor":
                        plan, anchor, *_ = operation.load(args.plan_id)
                        value = operation.record(plan, "starting", anchor)
                    case "execute":
                        value = operation.execute(operation.load(args.plan_id),
                                                  after_commit=interrupt_at(args.interrupt_after_header))
                    case "verify":
                        plan, _, rows, schemas, store, capture = operation.load(args.plan_id)
                        value = operation.record(plan, "repaired", operation.verify_repair(plan, rows, schemas, store, capture))
                    case "approve":
                        value = operation.approve(args.report_id, args.operator)
                    case "rollback":
                        value = operation.rollback(args.operator)
                    case "read-active":
                        value = operation.read_active()
        print(json_bytes(value).decode(), end="")
        return 2 if value and (value.get("status") == "REFUSED" or value.get("verdict", "VERIFIED") != "VERIFIED") else 0
    except Exception as defect:
        print(json_bytes({"status": "REFUSED", "reason": str(defect)}).decode(), end="")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
