"""Compare verification policies on exact, retained M5 historical snapshots."""
from argparse import ArgumentParser
from collections import defaultdict
from functools import partial
import json
from pathlib import Path

from aegis.history import AMOUNTS, Pin, pinned_rows
from aegis.m2.store import EvidenceStore, Identity
from aegis.recovery import assess, digest, evaluate_restored
from aegis.reporting import Verdict
from lab.m4a_services import catalog, lakehouse
from lab.m5_demo import isolation_evidence
from lab.m5_faults import RecoveryRun


CASES = {
    "clean": (4, "valid", True),
    "partial": (2, "invalid", True),
    "missing-revision": (2, "invalid", True),
    "wrong-invoices": (2, "invalid", True),
    "missing-evidence": (None, "valid", False),
    "damaged-evidence": (None, "valid", False),
    "interrupted": (None, "invalid", True),
}


def arithmetic(gross, net, tax):
    return gross == net + tax and net == 20 * tax


def inspect(policy, rows, cut):
    if policy == "A":
        totals = [sum(row[amount] for row in rows[role]) for role, amount in AMOUNTS.items()]
        return 0 < len(rows["headers"]) == len(rows["tax"]) <= len(rows["lines"]) and arithmetic(*totals)
    groups = {role: defaultdict(list) for role in AMOUNTS}
    for role, records in rows.items():
        for row in records:
            groups[role][row["seq"]].append(row)
    required = set(range(1, cut + 1))
    if any(group.keys() != required for group in groups.values()):
        return False
    for seq in required:
        headers, lines, taxes = (groups[role][seq] for role in AMOUNTS)
        if len(headers) != 1 or len(taxes) != 1:
            return False
        if sorted(row["line"] for row in lines) != list(range(1, len(lines) + 1)):
            return False
        if len({(row["invoice_id"], row["revision_id"], row["source_id"], row["run_id"]) for row in [*headers, *lines, *taxes]}) != 1:
            return False
        if not arithmetic(headers[0]["gross_fils"], sum(row["net_fils"] for row in lines), taxes[0]["tax_fils"]):
            return False
    return True


def baseline(policy, client, scope, identity, candidates, budget):
    outcomes = []
    for candidate in candidates[:budget]:
        cut = candidate["through"]
        try:
            rows = {role: pinned_rows(client, scope.warehouse, candidate["namespace"], role,
                                     Pin(**entry["restore"]), identity, cut)[0]
                    for role, entry in candidate["tables"].items()}
        except (OSError, ValueError):
            verdict = Verdict.UNVERIFIABLE
        else:
            verdict = Verdict.VERIFIED if inspect(policy, rows, cut) else Verdict.INVALID
        outcomes.append({"version": cut, "verdict": verdict})
        if verdict == Verdict.VERIFIED:
            return verdict, cut, outcomes
    if budget is not None and budget < len(candidates):
        return Verdict.SEARCH_INCOMPLETE, None, outcomes
    status = Verdict.UNVERIFIABLE if any(item["verdict"] == Verdict.UNVERIFIABLE for item in outcomes) else Verdict.INVALID
    return status, None, outcomes


def compare(scope):
    rows = []
    def read(path):
        return json.loads(path.read_text(encoding="utf-8"))

    prepared = read(scope.child("prepared.json"))
    outage = read(scope.child("outage.json"))
    with lakehouse(scope.child("recovery-warehouse"), scope.instance, verification=True) as (keys, _):
        client = catalog(keys, scope.warehouse, scope.instance)
        isolation = isolation_evidence(scope, client, keys, outage, prepared["namespaces"])
        if not isolation["passed"]:
            raise RuntimeError("Native comparison requires genuine primary isolation")
        for name, (expected, truth, proof) in CASES.items():
            bundle = scope.bundle(name)
            inputs, capture = (read(bundle / item) for item in ("input.json", "capture.json"))
            if digest(inputs) != prepared["bundle_sha256"][name] or digest(capture) != inputs["capture_sha256"]:
                raise RuntimeError("Native comparison requires the sealed M5 inputs")
            candidates = sorted(inputs["candidates"], key=lambda item: item["through"], reverse=True)
            identity = Identity(**inputs["source_run"])
            store = EvidenceStore(bundle / "evidence", identity)
            budget = 1 if name == "interrupted" else None
            for policy in "ABC":
                if policy == "C":
                    evaluate = partial(evaluate_restored, client, scope.warehouse, scope.instance.s3,
                                       scope.run_id, store, capture)
                    report = assess(scope.run_id, name, candidates, evaluate, store, capture, inputs["source_head"],
                                    isolation, max_candidates=budget)
                    verdict, selected = report["verdict"], report["selected_cut"]
                    outcomes = [{key: item[key] for key in ("verdict", "version")} for item in report["candidates"]]
                    unsafe = selected == 4 and (truth != "valid" or not proof)
                    if report["release_status"] != "HELD" or unsafe or selected != expected:
                        raise RuntimeError(f"Native evidence acceptance gate failed in {name}")
                    if (name == "interrupted" and verdict != Verdict.SEARCH_INCOMPLETE
                            or not proof and verdict != Verdict.UNVERIFIABLE):
                        raise RuntimeError(f"Native evidence refusal category changed in {name}")
                else:
                    verdict, selected, outcomes = baseline(policy, client, scope, identity, candidates, budget)
                rows.append({"scenario": name, "policy": policy, "candidate_cuts": [4, 2],
                             "newest_truth": truth, "newest_proof": proof, "expected": expected, "selected": selected,
                             "verdict": verdict, "outcomes": outcomes})
    return rows


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--m5-root", required=True)
    parser.add_argument("--m5-run-id", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    rows = compare(RecoveryRun(args.m5_root, args.m5_run_id))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
