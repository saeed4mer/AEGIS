"""Exercise the continuous PostgreSQL-to-Iceberg path with a small native Windows run."""

import argparse
from dataclasses import asdict
from pathlib import Path
from uuid import uuid4

from aegis.history import inventory_candidate
from aegis.history_coverage import CHANNELS
from aegis.lakehouse_schema import HISTORY_NAMESPACE
from aegis.m2.exporter import export
from aegis.m2.source import Source
from aegis.m2.store import EvidenceStore
from lab.aegis_cdc import Lab, add_lab_arguments
from lab.m3_stream import Worker
from lab.m3_verify import capture, write_committed
from lab.m3a_verify import Invoice, require, resources, tree_size
from lab.m4a_services import WAREHOUSE, catalog, lakehouse
from lab.m4a_verify import resource_sample
from lab.m4b_stream import HistoryWorker, await_input, capture_closed, ensure_tables, ensure_topics, save
from lab.m4b_verify import await_cut, make_spec, report


def verify_continuous(lab, root):
    root.mkdir(parents=True)
    lab.initialize()
    with lab.running(), lakehouse(root / "warehouse") as (keys, service):
        postgres = lab.postgres.source()
        identity = postgres.create_run(uuid4())
        initial = Invoice.sample(101)
        require(postgres.write(*initial.args(identity)) == (1, True), "Failed to create initial source invoice")
        lab.start_worker()
        upstream = Worker(lab)
        client = catalog(keys, WAREHOUSE)
        ensure_tables(client, HISTORY_NAMESPACE)
        with upstream.run("m4b-continuous"):
            baseline = capture(lab, lab.prefix, "baseline", 4, upstream)
            require(len(baseline) == 4, "Unexpected initial baseline size")
            ensure_topics(lab, lab.prefix, CHANNELS)
            state = root / "writer"
            spec = make_spec(lab, state, identity, HISTORY_NAMESPACE, lab.prefix, len(baseline))
            writer = HistoryWorker(lab, state, keys, spec)
            with writer.run("continuous"):
                await_cut(client, spec, 1, worker=writer)
                for seq, invoice in enumerate((Invoice.sample(202), Invoice.sample(303)), 2):
                    write_committed(postgres, identity, invoice, seq)
                    capture(lab, lab.prefix, "revisions", seq - 1, upstream)
                    await_cut(client, spec, seq, worker=writer)
                    print(f"PostgreSQL commit {seq} reached all three Iceberg snapshots.", flush=True)
                checkpoint = writer.checkpoint_after("EMIT 3")
                offsets = await_input(lab, writer, baseline=len(baseline), revisions=2)
                observed = resources(lab)
                for name, pid in (("m3-flink", upstream.process.pid), ("m4-flink", writer.process.pid),
                                  ("seaweedfs", service["pid"])):
                    observed.append({"service": name, "Id": pid, **resource_sample(pid)})
                candidate = inventory_candidate(client, HISTORY_NAMESPACE, identity, 3)
            require(not capture(lab, lab.prefix, "dlq", worker=upstream), "Unexpected M3 DLQ in continuous test")
        auditor = Source.from_credentials(lab.postgres.root / "access" / "auditor" / "credentials.json")
        store = EvidenceStore(root / "evidence", identity)
        require(export(auditor, store) == 3, "Independent evidence export failed")
        lab.stop_worker()
        lab.postgres.stop()
        closed = capture_closed(lab, spec, 3)
        save(root / "capture.json", closed)
        save(root / "candidate-3.json", asdict(candidate))
        result = report(root, "continuous-history", client, spec, store, closed, [candidate])
        require(result["selected"] and result["selected"]["version"] == 3, "Continuous pipeline did not verify cut 3")
    save(root / "continuous-observed.json", {"checkpoint": str(checkpoint), "offsets": offsets,
                                            "processes": observed, "checkpoint_bytes": tree_size(state / "checkpoints")})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_lab_arguments(parser)
    args = parser.parse_args()
    root = Path(args.root).resolve()
    verify_continuous(Lab(root / "source", args.tools, args.pg_bin), root)


if __name__ == "__main__":
    main()
