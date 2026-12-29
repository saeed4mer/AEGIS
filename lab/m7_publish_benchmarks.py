"""Extract small machine-readable benchmark evidence from the local raw JSON."""
from argparse import ArgumentParser
import csv
import json
from pathlib import Path


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    raw = json.loads(args.results.read_text(encoding="utf-8"))
    if not raw["scales"] or raw["failures"]:
        parser.error("Publish only completed results")
    args.destination.mkdir(parents=True, exist_ok=True)
    fields = ["invoices", "scenario", "policy", "repetition", "verdict", "selected", "outcomes",
              "latency_seconds", "cpu_seconds", "search_seconds", "snapshot_read_seconds",
              "evidence_comparison_seconds"]
    with (args.destination / "samples.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fields, lineterminator="\n")
        writer.writeheader()
        for scale in raw["scales"]:
            for sample in scale.pop("samples"):
                data = {**sample, "invoices": scale["invoices"],
                        "outcomes": json.dumps(sample["outcomes"], separators=(",", ":"))}
                for name in fields[-5:]:
                    if data[name] is not None:
                        data[name] = f"{data[name]:.8f}"
                writer.writerow(data)
    (args.destination / "summary.json").write_text(json.dumps(raw, indent=2, allow_nan=False) + "\n",
                                                  encoding="utf-8")


if __name__ == "__main__":
    main()
