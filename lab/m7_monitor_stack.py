"""Start local monitoring or validate it against a fresh native M6 drill."""
from argparse import ArgumentParser
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from time import monotonic, sleep, time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler

from lab.m7_drill import drill, require
from lab.m5_faults import RecoveryRun


ROOT = Path(__file__).resolve().parents[1]
MONITORING = ROOT / "monitoring"
PROM = "http://127.0.0.1:9097"
GRAFANA = "http://127.0.0.1:3097"
HTTP = build_opener(ProxyHandler({}))


def fetch(url):
    with HTTP.open(url, timeout=4) as response:
        return response.read().decode()


def wait(url, process, seconds=90):
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Service exited ({process.returncode}) before readiness: {url}")
        try:
            return fetch(url)
        except (OSError, URLError):
            sleep(0.5)
    raise RuntimeError(f"Local readiness check timed out: {url}")


@contextmanager
def service(command, root, name, *, cwd=ROOT, env=None):
    with (root / f"{name}.log").open("w", encoding="utf-8") as log:
        process = subprocess.Popen(command, cwd=cwd, env=env, stdout=log, stderr=subprocess.STDOUT,
                                   stdin=subprocess.DEVNULL, creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
        try:
            yield process
        finally:
            if process.poll() is None:
                process.send_signal(signal.CTRL_BREAK_EVENT)
                try:
                    process.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    process.wait(timeout=8)


def query(base, expression, *, start=None):
    args = {"query": expression}
    endpoint = "query"
    if start is not None:
        args.update(start=start, end=time(), step=1)
        endpoint = "query_range"
    response = json.loads(fetch(f"{base}/api/v1/{endpoint}?{urlencode(args)}"))
    if response["status"] != "success":
        raise RuntimeError(f"Prometheus query failed: {expression}")
    return response["data"]["result"]


def validate(args, root, assessments):
    start = time()
    scope = RecoveryRun(args.m5_root, args.m5_run_id)
    config = json.loads((ROOT / "benchmarks/config.json").read_text(encoding="utf-8"))
    pre = fetch("http://127.0.0.1:9467/metrics")
    (root / "pre.prom").write_text(pre, encoding="utf-8", newline="\n")
    require('aegis_verification_reports{verdict="UNVERIFIABLE"} 1' in pre, "Missing proof refusal in scrape")
    require("aegis_verified_cut 2" in pre, "Initial verified cut missing in scrape")
    result = drill(scope, args.workspace, config["native_objectives"], rollback=True)
    sleep(2)
    post = fetch("http://127.0.0.1:9467/metrics")
    (root / "post.prom").write_text(post, encoding="utf-8", newline="\n")
    dashboard = json.loads(fetch(f"{GRAFANA}/api/dashboards/uid/aegis-operations"))
    search = json.loads(fetch(f"{GRAFANA}/api/search?type=dash-db"))
    proxy = f"{GRAFANA}/api/datasources/proxy/uid/aegis-prometheus"
    queries = {target["expr"]: query(proxy, target["expr"]) for panel in dashboard["dashboard"]["panels"]
               for target in panel["targets"]}
    active = query(PROM, "aegis_active_manifest_cut", start=start)
    require(len(search) == 1 and search[0]["uid"] == "aegis-operations", "Expected one AEGIS dashboard")
    require(dashboard["meta"]["provisioned"] is True, "Dashboard is not provisioned")
    for expression, expected in {'up{job="aegis"}': "1", "aegis_verified_cut": "4",
                                 "aegis_active_manifest_cut": "2", "aegis_business_release_held": "1"}.items():
        require(len(queries[expression]) == 1 and queries[expression][0]["value"][1] == expected,
                f"Grafana query {expression} did not return {expected}")
    require(bool(active) and {item[1] for item in active[0]["values"]} >= {"2", "4"},
            "Prometheus did not capture both approved cuts")
    evidence = {"dashboard_uid": search[0]["uid"], "dashboards": len(search), "provisioned": True,
                "queries_through_grafana": queries, "active_cut_samples": active,
                "prometheus_build": json.loads(fetch(f"{PROM}/api/v1/status/buildinfo"))["data"]["version"],
                "grafana_build": json.loads(fetch(f"{GRAFANA}/api/health"))["version"],
                "native_active_cuts": result["active_cuts"],
                "assessment_roles": [path.parent.name for path in assessments]}
    (root / "validation.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("serve", "validate"))
    parser.add_argument("--m5-root", type=Path, required=True)
    parser.add_argument("--m5-run-id")
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--prometheus", type=Path, required=True)
    parser.add_argument("--grafana", type=Path, required=True, help="Extracted Grafana installation root")
    args = parser.parse_args()
    if args.action == "validate" and (not args.m5_run_id or args.workspace.exists()):
        parser.error("Validation requires the M5 run ID and a fresh M6 workspace")
    runtime = args.output.resolve()
    runtime.mkdir(parents=True, exist_ok=False)
    for directory in ("grafana-data", "grafana-logs", "grafana-plugins"):
        (runtime / directory).mkdir()
    assessments = [args.m5_root / "bundles" / case / "assessment.json" for case in ("partial", "missing-evidence")]
    exporter = [sys.executable, "-m", "lab.m7_monitor", "--workspace", str(args.workspace)]
    for assessment in assessments:
        exporter.extend(("--assessment", str(assessment)))
    grafana = args.grafana.resolve(strict=True)
    env = {**os.environ, "AEGIS_GRAFANA_DASHBOARDS": str(MONITORING / "grafana/dashboards"),
           "GF_PATHS_PROVISIONING": str(MONITORING / "grafana/provisioning"),
           "GF_PATHS_DATA": str(runtime / "grafana-data"), "GF_PATHS_LOGS": str(runtime / "grafana-logs"),
           "GF_PATHS_PLUGINS": str(runtime / "grafana-plugins"), "GF_SERVER_HTTP_ADDR": "127.0.0.1",
           "GF_SERVER_HTTP_PORT": "3097", "GF_AUTH_ANONYMOUS_ENABLED": "true",
           "GF_AUTH_ANONYMOUS_ORG_ROLE": "Viewer", "GF_AUTH_DISABLE_LOGIN_FORM": "true",
           "GF_ANALYTICS_REPORTING_ENABLED": "false", "GF_ANALYTICS_CHECK_FOR_UPDATES": "false",
           "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES": "false", "GF_PLUGINS_PREINSTALL_DISABLED": "true"}
    try:
        with ExitStack() as stack:
            exporter_process = stack.enter_context(service(exporter, runtime, "exporter"))
            wait("http://127.0.0.1:9467/metrics", exporter_process)
            prometheus_process = stack.enter_context(service([str(args.prometheus.resolve(strict=True)),
                f"--config.file={MONITORING / 'prometheus.yml'}", f"--storage.tsdb.path={runtime / 'prometheus-data'}",
                "--web.listen-address=127.0.0.1:9097"], runtime, "prometheus"))
            wait(f"{PROM}/-/ready", prometheus_process)
            grafana_process = stack.enter_context(service([str(grafana / "bin/grafana.exe"), "server",
                "--homepath", str(grafana)], runtime, "grafana", cwd=grafana, env=env))
            wait(f"{GRAFANA}/api/dashboards/uid/aegis-operations", grafana_process)
            print(f"Dashboard at {GRAFANA}/d/aegis-operations", flush=True)
            if args.action == "validate":
                validate(args, runtime, assessments)
                print(f"Monitoring evidence at {runtime / 'validation.json'}", flush=True)
            else:
                while True:
                    sleep(1)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
