"""Run the native Windows S3 gateway and Iceberg REST catalog in one process."""

import json
import os
import secrets
import signal
import socket
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import ProxyHandler, build_opener

import pyarrow.fs as fs
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchNamespaceError

REPO = Path(__file__).resolve().parents[1]
RUNTIME = REPO / ".venv" / "lakehouse"
JAVA = REPO / ".venv" / "cdc-tools" / "jdk-21.0.13.1+2" / "bin" / "java.exe"
WEED = RUNTIME / "seaweedfs-4.59" / "weed.exe"
HOST = "127.0.0.1"
S3 = f"http://{HOST}:18333"
REST = f"http://{HOST}:18181"
BUSINESS_BUCKET = "aegis-history"
PROBE_BUCKET = "aegis-m4a-probe"
REGION = "us-east-1"
WAREHOUSE = f"s3://{BUSINESS_BUCKET}"
PROBE_WAREHOUSE = f"s3://{PROBE_BUCKET}"
HTTP = build_opener(ProxyHandler({}))


def credentials(root, *, create=False):
    path = root / "credentials.json"
    if create:
        grants = {
            "catalog": ["Admin"],
            "objects": [
                f"{action}:{bucket}"
                for bucket in (BUSINESS_BUCKET, PROBE_BUCKET) for action in ("Read", "Write", "List")
            ],
        }
        config = {"identities": [
            {"name": name, "actions": actions,
             "credentials": [{"accessKey": secrets.token_hex(10), "secretKey": secrets.token_hex(20)}]}
            for name, actions in grants.items()
        ]}
        try:
            with path.open("x", encoding="utf-8") as stream:
                json.dump(config, stream, indent=2)
        except FileExistsError:
            pass
    config = json.loads(path.read_text(encoding="utf-8"))
    return {identity["name"]: identity["credentials"][0] for identity in config["identities"]}


def object_store(keys):
    objects = keys["objects"]
    return fs.S3FileSystem(
        endpoint_override=S3, region=REGION,
        access_key=objects["accessKey"], secret_key=objects["secretKey"],
        connect_timeout=2, request_timeout=4,
        retry_strategy=fs.AwsStandardS3RetryStrategy(max_attempts=1),
    )


def catalog(keys, warehouse):
    control = keys["catalog"]
    objects = keys["objects"]
    return load_catalog("aegis", **{
        "type": "rest", "uri": REST, "warehouse": warehouse,
        "rest.auth.type": "oauth2", "oauth2-server-uri": f"{REST}/v1/oauth/tokens",
        "credential": f"{control['accessKey']}:{control['secretKey']}",
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        "s3.endpoint": S3, "s3.region": REGION,
        "s3.access-key-id": objects["accessKey"], "s3.secret-access-key": objects["secretKey"],
        "s3.force-virtual-addressing": "false",
    })


def health(keys):
    store = object_store(keys)
    for bucket in (BUSINESS_BUCKET, PROBE_BUCKET):
        if store.get_file_info(bucket).type != fs.FileType.Directory:
            raise RuntimeError(f"S3 bucket {bucket} is missing")
        catalog(keys, f"s3://{bucket}").list_namespaces()


def anonymous_status(url):
    try:
        with HTTP.open(url, timeout=3) as response:
            return response.status
    except HTTPError as error:
        return error.code


@contextmanager
def service(root, name, command, env):
    with (root / f"{name}.log").open("ab") as log:
        log.write(f"\nAEGIS launch {time.strftime('%Y-%m-%d %H:%M:%S %z')}\n".encode())
        log.flush()
        process = subprocess.Popen(
            command, cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        )
        record = {"pid": process.pid}
        try:
            yield process, record
        finally:
            record["forced_stop"] = False
            if process.poll() is None:
                try:
                    process.send_signal(signal.CTRL_BREAK_EVENT)
                    process.wait(timeout=20)
                except (OSError, subprocess.TimeoutExpired):
                    record["forced_stop"] = True
                    process.terminate()
                    process.wait(timeout=10)
            record["exit_code"] = process.returncode


def client_environment(keys):
    control = keys["catalog"]
    objects = keys["objects"]
    return {
        **os.environ, "AEGIS_S3_ACCESS_KEY": objects["accessKey"],
        "AEGIS_S3_SECRET_KEY": objects["secretKey"],
        "AEGIS_REST_CREDENTIAL": f"{control['accessKey']}:{control['secretKey']}",
        "AWS_EC2_METADATA_DISABLED": "true",
    }


@contextmanager
def lakehouse(root):
    if not WEED.is_file():
        raise FileNotFoundError(f"Missing {WEED}. Install the M4A runtime first.")
    for port in (12535, 18181, 18333, 18888, 19333, 19340, 22535, 28333, 28888, 29333, 29340):
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            listener.bind((HOST, port))

    (root / "seaweed").mkdir(parents=True, exist_ok=True)
    keys = credentials(root, create=True)
    weed_args = [
        str(WEED), "mini", f"-ip={HOST}", f"-ip.bind={HOST}", "-dir=seaweed",
        "-master.port=19333", "-master.telemetry=false", "-master.volumeSizeLimitMB=128",
        "-volume.port=19340", "-volume.max=8", "-filer.port=18888",
        "-s3.port=18333", "-s3.config=credentials.json", f"-s3.region={REGION}",
        "-s3.iam=false", "-s3.port.iceberg=18181", "-s3.port.lance=0", f"-s3.externalUrl={S3}",
        f"-tableBucket={BUSINESS_BUCKET},{PROBE_BUCKET}",
        "-admin.ui=false", "-admin.allowInsecureBind=false", "-admin.port.legacy=0",
        "-webdav=false", "-mq.broker=false",
    ]
    env = dict(
        os.environ, GOMAXPROCS="2", GOMEMLIMIT="128MiB", AWS_EC2_METADATA_DISABLED="true",
        WEED_ADMIN_PASSWORD=secrets.token_hex(32),
        WEED_JWT_SIGNING_KEY=secrets.token_hex(32), WEED_JWT_SIGNING_READ_KEY=secrets.token_hex(32),
        WEED_JWT_FILER_SIGNING_KEY=secrets.token_hex(32), WEED_JWT_FILER_SIGNING_READ_KEY=secrets.token_hex(32),
    )
    with service(root, "seaweed", weed_args, env) as (process, record):
        deadline = time.monotonic() + 70
        while True:
            if process.poll() is not None:
                raise RuntimeError(f"SeaweedFS exited ({process.returncode}). See {root / 'seaweed.log'}")
            try:
                health(keys)
                break
            except (OSError, RuntimeError, NoSuchNamespaceError) as error:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"Lakehouse health checks timed out. See logs in {root}") from error
                time.sleep(1)
        yield keys, record
