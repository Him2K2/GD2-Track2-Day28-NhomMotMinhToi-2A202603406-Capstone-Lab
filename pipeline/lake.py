"""Truy cập lakehouse: bảng Delta và file JSON trên MinIO (bucket `lake`). Trạng thái pipeline CHỈ nằm ở đây."""
import datetime as dt
import json
import os
import uuid

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from pyarrow import fs as pafs

BUCKET = os.environ.get("LAKE_BUCKET", "lake")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_KEY = os.environ.get("S3_ACCESS_KEY", "minioadmin")
S3_SECRET = os.environ["S3_SECRET_KEY"]

STORAGE = {
    "AWS_ENDPOINT_URL": S3_ENDPOINT,
    "AWS_ACCESS_KEY_ID": S3_KEY,
    "AWS_SECRET_ACCESS_KEY": S3_SECRET,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",   # một writer duy nhất (pipeline, max_active_runs=1)
}
_fs = pafs.S3FileSystem(access_key=S3_KEY, secret_key=S3_SECRET, endpoint_override=S3_ENDPOINT,
                        scheme="http", region="us-east-1")


def uri(path: str) -> str:
    return f"s3://{BUCKET}/{path}"


def exists(path: str) -> bool:
    try:
        return DeltaTable.is_deltatable(uri(path), storage_options=STORAGE)
    except Exception:
        return False


def read(path: str, version: int | None = None) -> pa.Table | None:
    if not exists(path):
        return None
    t = DeltaTable(uri(path), storage_options=STORAGE, version=version)
    return t.to_pyarrow_table()


def version(path: str) -> int | None:
    if not exists(path):
        return None
    return DeltaTable(uri(path), storage_options=STORAGE).version()


def write(path: str, table: pa.Table, mode: str) -> int:
    write_deltalake(uri(path), table, mode=mode, storage_options=STORAGE,
                    schema_mode="overwrite" if mode == "overwrite" else None)
    return DeltaTable(uri(path), storage_options=STORAGE).version()


# ---------------------------------------------------------------- file JSON (manifest, lineage, contract)
def put_json(path: str, obj) -> None:
    with _fs.open_output_stream(f"{BUCKET}/{path}") as f:
        f.write(json.dumps(obj, ensure_ascii=False, indent=1, default=str).encode("utf-8"))


def get_json(path: str, default=None):
    try:
        with _fs.open_input_stream(f"{BUCKET}/{path}") as f:
            return json.loads(f.read().decode("utf-8"))
    except (FileNotFoundError, OSError):
        return default


def list_json(prefix: str) -> list[str]:
    sel = pafs.FileSelector(f"{BUCKET}/{prefix}", recursive=True, allow_not_found=True)
    return sorted(i.path[len(BUCKET) + 1:] for i in _fs.get_file_info(sel) if i.path.endswith(".json"))


# ---------------------------------------------------------------- OpenLineage
NS = "vin-day28"


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def lineage(step: str, event: str, run_id: str, inputs=(), outputs=(), row_count=None, error=None) -> None:
    run_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{run_id}/{step}"))
    out = []
    for o in outputs:
        ds = {"namespace": f"s3://{BUCKET}", "name": o}
        if row_count is not None:
            ds["outputFacets"] = {"outputStatistics": {"_producer": NS, "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json",
                                                       "rowCount": int(row_count)}}
        out.append(ds)
    ev = {
        "eventType": event, "eventTime": now(), "producer": f"https://example.local/{NS}/pipeline",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
        "run": {"runId": run_uuid, "facets": {"airflow_run_id": {"_producer": NS, "value": run_id}}},
        "job": {"namespace": NS, "name": step},
        "inputs": [{"namespace": f"s3://{BUCKET}", "name": i} for i in inputs],
        "outputs": out,
    }
    if error:
        ev["run"]["facets"]["errorMessage"] = {"_producer": NS, "message": str(error)[:500], "programmingLanguage": "python"}
    day = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d")
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%H%M%S%f")
    put_json(f"lineage/{day}/{stamp}-{step}-{event}.json", ev)
