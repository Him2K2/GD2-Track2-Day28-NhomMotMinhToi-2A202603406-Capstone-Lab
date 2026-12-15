"""Pipeline lakehouse Day 28: Kafka(CDC) -> Bronze -> Silver -> contract -> Gold -> publish (Delta trên MinIO),
và tài liệu JSON -> Bronze -> Silver -> contract -> embed (LiteLLM alias `embed`) -> Qdrant `docs`.

Mỗi bước là một lời gọi HTTP idempotent (Airflow chỉ điều phối, dữ liệu không đi qua Airflow).
"""
import datetime as dt
import hashlib
import hmac
import json
import logging
import os
import re
import threading
import time

import duckdb
import httpx
import psycopg
import pyarrow as pa
import yaml
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse, PlainTextResponse
from kafka import KafkaConsumer, TopicPartition
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel

import lake

log = logging.getLogger("pipeline")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("kafka").setLevel(logging.WARNING)

PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
PG_DSN = os.environ["INGEST_DSN"]
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_KEY = os.environ.get("LITELLM_KEY", "")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_KEY = os.environ.get("QDRANT_API_KEY", "")
DOCS_FILE = os.environ.get("DOCS_FILE", "/data/docs/docs.json")
CONTRACT_FILE = os.environ.get("CONTRACT_FILE", "/app/contracts/silver.yaml")
EMBED_DIM = 384

TOPICS = {"vin.crm.accounts": "accounts", "vin.erp.orders": "orders", "vin.erp.credit_requests": "credit_requests"}
ID_RE = {"accounts": re.compile(r"^C-\d+$"), "orders": re.compile(r"^O-\d+$"), "credit_requests": re.compile(r"^R-\d+$")}
COLUMNS = {
    "accounts": [("id", pa.string()), ("display_name", pa.string()), ("region", pa.string()), ("segment", pa.string()),
                 ("status", pa.string()), ("credit_vnd", pa.int64()), ("updated_at", pa.string())],
    "orders": [("id", pa.string()), ("account_id", pa.string()), ("amount_vnd", pa.int64()), ("status", pa.string()),
               ("updated_at", pa.string())],
    "credit_requests": [("id", pa.string()), ("account_id", pa.string()), ("requested_vnd", pa.int64()), ("reason", pa.string()),
                        ("status", pa.string()), ("idempotency_key", pa.string()), ("updated_at", pa.string())],
}
BRONZE_SCHEMA = pa.schema([("topic", pa.string()), ("offset_id", pa.int64()), ("key_id", pa.string()), ("op", pa.string()),
                           ("after_json", pa.string()), ("source_ms", pa.int64()), ("ingested_at", pa.string()),
                           ("airflow_run_id", pa.string())])
DOC_BRONZE_SCHEMA = pa.schema([("seq", pa.int64()), ("doc_id", pa.string()), ("op", pa.string()), ("revision", pa.string()),
                               ("doc_json", pa.string()), ("ingested_at", pa.string())])
DOC_COLS = ["doc_id", "title", "category", "min_role", "content", "revision"]

STEPS = Counter("day28_pipeline_steps_total", "Số lần chạy bước pipeline", ["step", "outcome"])
GOLD_VERSION = Gauge("day28_pipeline_gold_version", "Phiên bản Gold đã công bố")
PUBLISHED = Gauge("day28_pipeline_published_seconds", "Unix time lần publish Gold gần nhất")
CDC_DELAY = Gauge("day28_pipeline_cdc_delay_seconds", "Độ trễ CDC của lô bronze gần nhất (ingest - source)")
BRONZE_HEARTBEAT = Gauge("day28_pipeline_bronze_heartbeat_seconds", "Unix time lần bước bronze chạy xong (nhịp tim)")
QUARANTINE = Counter("day28_pipeline_quarantine_total", "Số bản ghi bị cách ly", ["reason"])

app = FastAPI(title="vin-day28 pipeline")


@app.on_event("startup")
def _restore_gauges():
    """Sau restart, khôi phục gauge Gold từ manifest đã công bố (trạng thái nằm trong lake, không trong process)."""
    try:
        m = lake.get_json("manifests/latest.json")
        if m:
            GOLD_VERSION.set(m["gold_version"])
            PUBLISHED.set(dt.datetime.fromisoformat(m["published_at"]).timestamp())
            if m.get("cdc_delay_seconds") is not None:
                CDC_DELAY.set(m["cdc_delay_seconds"])
    except Exception as e:  # noqa: BLE001
        log.warning("không khôi phục được gauge: %s", e)
_lock = threading.Lock()   # một bước tại một thời điểm (single writer cho Delta)


def auth(authorization: str = Header(default="")):
    tok = authorization.removeprefix("Bearer ").strip()
    if not hmac.compare_digest(tok.encode(), PIPELINE_TOKEN.encode()):
        raise HTTPException(401, "invalid token")


class StepBody(BaseModel):
    airflow_run_id: str = "manual"


def _now_s() -> float:
    return time.time()


def _arrow(rows: list[dict], cols) -> pa.Table:
    schema = pa.schema(cols) if not isinstance(cols, pa.Schema) else cols
    return pa.Table.from_pylist(rows, schema=schema)


def _ddb(**tables) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    for name, t in tables.items():
        if t is not None:
            con.register(name, t)
    return con


# ============================================================== data pipeline
def step_bronze(run_id: str) -> dict:
    existing = lake.read("bronze/cdc")
    done = {}
    if existing is not None and existing.num_rows:
        r = _ddb(b=existing).execute("SELECT topic, max(offset_id) FROM b GROUP BY topic").fetchall()
        done = {t: int(o) for t, o in r}
    lake.lineage("bronze", "START", run_id, inputs=list(TOPICS), outputs=["bronze/cdc"])

    consumer = KafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False, consumer_timeout_ms=3000,
                             client_id="vin-pipeline", request_timeout_ms=30000, api_version_auto_timeout_ms=10000)
    try:
        known = consumer.topics()
        tps = [TopicPartition(t, 0) for t in TOPICS if t in known]
        if not tps:
            return {"changed": False, "rows": 0, "note": "chưa có topic CDC"}
        consumer.assign(tps)
        ends = consumer.end_offsets(tps)
        for tp in tps:
            consumer.seek(tp, done.get(tp.topic, -1) + 1)
        rows, bad, max_src = [], [], 0
        deadline = time.time() + 45
        while time.time() < deadline and any(consumer.position(tp) < ends[tp] for tp in tps):
            batch = consumer.poll(timeout_ms=2000, max_records=5000)
            for tp, msgs in batch.items():
                table = TOPICS[tp.topic]
                for m in msgs:
                    if m.value is None:            # tombstone sau delete: bỏ qua
                        continue
                    try:
                        key = json.loads(m.key) if m.key else {}
                        val = json.loads(m.value)
                        op = val.get("op")
                        rec = val.get("after") if op != "d" else val.get("before")
                        kid = (key or {}).get("id") or (rec or {}).get("id")
                        if op not in ("c", "u", "d", "r") or not kid or not ID_RE[table].match(str(kid)):
                            raise ValueError(f"envelope sai: op={op} id={kid}")
                        src = int((val.get("source") or {}).get("ts_ms") or val.get("ts_ms") or 0)
                        max_src = max(max_src, src)
                        rows.append({"topic": tp.topic, "offset_id": m.offset, "key_id": str(kid), "op": op,
                                     "after_json": json.dumps(val.get("after"), ensure_ascii=False) if op != "d" else None,
                                     "source_ms": src, "ingested_at": lake.now(), "airflow_run_id": run_id})
                    except Exception as e:  # noqa: BLE001
                        bad.append({"topic": tp.topic, "offset_id": m.offset, "error": str(e)[:300],
                                    "raw": (m.value or b"")[:2000].decode("utf-8", "replace"), "airflow_run_id": run_id,
                                    "at": lake.now()})
    finally:
        consumer.close()

    if bad:
        lake.write("quarantine/envelope", pa.Table.from_pylist(bad), "append")
        QUARANTINE.labels("envelope").inc(len(bad))
    BRONZE_HEARTBEAT.set(_now_s())
    if not rows:
        lake.lineage("bronze", "COMPLETE", run_id, inputs=list(TOPICS), outputs=["bronze/cdc"], row_count=0)
        return {"changed": False, "rows": 0, "quarantined": len(bad)}
    v = lake.write("bronze/cdc", _arrow(rows, BRONZE_SCHEMA), "append")
    delay = max(0.0, _now_s() - max_src / 1000) if max_src else 0.0
    CDC_DELAY.set(delay)
    lake.put_json("manifests/bronze_state.json", {"last_batch_rows": len(rows), "cdc_delay_seconds": round(delay, 3),
                                                   "bronze_version": v, "at": lake.now()})
    lake.lineage("bronze", "COMPLETE", run_id, inputs=list(TOPICS), outputs=["bronze/cdc"], row_count=len(rows))
    return {"changed": True, "rows": len(rows), "quarantined": len(bad), "bronze_version": v, "cdc_delay_seconds": round(delay, 3)}


def step_silver(run_id: str) -> dict:
    lake.lineage("silver", "START", run_id, inputs=["bronze/cdc"], outputs=[f"silver/{t}" for t in COLUMNS])
    b = lake.read("bronze/cdc")
    out = {}
    for topic, table in TOPICS.items():
        rows = []
        if b is not None and b.num_rows:
            latest = _ddb(b=b).execute("""
                SELECT op, after_json FROM (
                  SELECT *, row_number() OVER (PARTITION BY key_id ORDER BY offset_id DESC) rn FROM b WHERE topic = ?
                ) WHERE rn = 1 AND op <> 'd' ORDER BY key_id""", [topic]).fetchall()
            for _, aj in latest:
                rec = json.loads(aj)
                rows.append({c: (int(rec[c]) if t == pa.int64() and rec.get(c) is not None else rec.get(c)) for c, t in COLUMNS[table]})
        v = lake.write(f"silver/{table}", _arrow(rows, COLUMNS[table]), "overwrite")
        out[table] = {"rows": len(rows), "version": v}
    lake.lineage("silver", "COMPLETE", run_id, inputs=["bronze/cdc"], outputs=[f"silver/{t}" for t in COLUMNS],
                 row_count=sum(x["rows"] for x in out.values()))
    return {"changed": True, "tables": out}


def _contract(run_id: str, datasets: list[str], views: dict, step: str) -> dict:
    spec = yaml.safe_load(open(CONTRACT_FILE, encoding="utf-8"))
    con = _ddb(**views)
    results, failed = [], []
    for ds in datasets:
        for chk in spec["datasets"][ds]:
            n = int(con.execute(chk["sql"]).fetchone()[0])
            results.append({"dataset": ds, "check": chk["name"], "violations": n})
            if n > 0:
                sample = []
                q = chk["sql"].strip()
                if re.match(r"(?is)^SELECT\s+count\(\*\)\s+FROM", q):
                    sample = con.execute(re.sub(r"(?is)^SELECT\s+count\(\*\)", "SELECT *", q, count=1) + " LIMIT 20").fetch_arrow_table().to_pylist()
                failed.append({"dataset": ds, "check": chk["name"], "violations": n, "sample": sample})
    report = {"run_id": run_id, "step": step, "at": lake.now(), "contract": spec["id"], "version": spec["version"],
              "checks": len(results), "failed": len(failed), "results": results}
    day = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d")
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)
    lake.put_json(f"contracts/{day}/{safe}-{step}.json", report)
    if failed:
        qrows = [{"airflow_run_id": run_id, "step": step, "dataset": f["dataset"], "check": f["check"], "violations": f["violations"],
                  "row_json": json.dumps(s, ensure_ascii=False, default=str), "at": lake.now()}
                 for f in failed for s in (f["sample"] or [{}])]
        lake.write("quarantine/contract", pa.Table.from_pylist(qrows), "append")
        QUARANTINE.labels("contract").inc(len(qrows))
    return {"report": report, "failed": failed}


def step_contract(run_id: str) -> dict:
    lake.lineage("contract", "START", run_id, inputs=[f"silver/{t}" for t in COLUMNS], outputs=["contracts"])
    views = {t: lake.read(f"silver/{t}") for t in COLUMNS}
    if any(v is None for v in views.values()):
        raise HTTPException(422, {"message": "Silver chưa có dữ liệu", "failed": ["silver_missing"]})
    r = _contract(run_id, list(COLUMNS), views, "contract")
    if r["failed"]:
        lake.lineage("contract", "FAIL", run_id, inputs=[f"silver/{t}" for t in COLUMNS], outputs=["contracts", "quarantine/contract"],
                     error=", ".join(f["check"] for f in r["failed"]))
        raise HTTPException(422, {"message": "Silver vi phạm data contract: Gold KHÔNG được công bố",
                                  "failed": [{k: f[k] for k in ("dataset", "check", "violations")} for f in r["failed"]]})
    lake.lineage("contract", "COMPLETE", run_id, inputs=[f"silver/{t}" for t in COLUMNS], outputs=["contracts"],
                 row_count=r["report"]["checks"])
    return {"ok": True, "checks": r["report"]["checks"]}


GOLD_FACTS_SQL = """
SELECT a.id AS account_id, a.display_name, a.region, a.segment, a.status, a.credit_vnd,
       coalesce(o.confirmed_orders, 0)::INTEGER AS confirmed_orders,
       coalesce(o.confirmed_total_vnd, 0)::BIGINT AS confirmed_total_vnd,
       coalesce(o.paid_orders, 0)::INTEGER AS paid_orders,
       coalesce(r.open_requests, 0)::INTEGER AS open_requests
FROM accounts a
LEFT JOIN (SELECT account_id,
                  count(*) FILTER (WHERE status IN ('confirmed','paid')) AS confirmed_orders,
                  sum(amount_vnd) FILTER (WHERE status IN ('confirmed','paid')) AS confirmed_total_vnd,
                  count(*) FILTER (WHERE status = 'paid') AS paid_orders
           FROM orders GROUP BY account_id) o ON o.account_id = a.id
LEFT JOIN (SELECT account_id, count(*) FILTER (WHERE status = 'submitted') AS open_requests
           FROM credit_requests GROUP BY account_id) r ON r.account_id = a.id
ORDER BY a.id
"""
REGION_SQL = """
SELECT region, count(*)::INTEGER AS accounts, sum(credit_vnd)::BIGINT AS total_credit_vnd,
       sum(confirmed_total_vnd)::BIGINT AS confirmed_total_vnd, sum(open_requests)::INTEGER AS open_requests
FROM facts GROUP BY region ORDER BY region
"""


def step_gold(run_id: str) -> dict:
    ins = [f"silver/{t}" for t in COLUMNS]
    lake.lineage("gold", "START", run_id, inputs=ins, outputs=["gold/account_facts", "gold/region_summary"])
    con = _ddb(**{t: lake.read(f"silver/{t}") for t in COLUMNS})
    facts = con.execute(GOLD_FACTS_SQL).fetch_arrow_table()
    con.register("facts", facts)
    region = con.execute(REGION_SQL).fetch_arrow_table()
    v = lake.write("gold/account_facts", facts, "overwrite")
    rv = lake.write("gold/region_summary", region, "overwrite")
    lake.lineage("gold", "COMPLETE", run_id, inputs=ins, outputs=["gold/account_facts", "gold/region_summary"], row_count=facts.num_rows)
    return {"changed": True, "account_facts": {"version": v, "rows": facts.num_rows}, "region_summary": {"version": rv, "rows": region.num_rows}}


def step_publish(run_id: str) -> dict:
    lake.lineage("publish", "START", run_id, inputs=["gold/account_facts"], outputs=["serving.account_features", "manifests/latest.json"])
    v = lake.version("gold/account_facts")
    facts = lake.read("gold/account_facts", version=v).to_pylist()
    published_at = dt.datetime.now(dt.timezone.utc)
    # MỘT transaction; vai trò ingest không có quyền TEMP -> upsert trực tiếp + xóa khách không còn trong Gold
    with psycopg.connect(PG_DSN) as conn, conn.cursor() as cur:
        cur.executemany("""INSERT INTO serving.account_features (account_id, display_name, region, segment, credit_vnd,
                             confirmed_orders, confirmed_total_vnd, open_requests, gold_version, published_at)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                           ON CONFLICT (account_id) DO UPDATE SET display_name=EXCLUDED.display_name, region=EXCLUDED.region,
                             segment=EXCLUDED.segment, credit_vnd=EXCLUDED.credit_vnd, confirmed_orders=EXCLUDED.confirmed_orders,
                             confirmed_total_vnd=EXCLUDED.confirmed_total_vnd, open_requests=EXCLUDED.open_requests,
                             gold_version=EXCLUDED.gold_version, published_at=EXCLUDED.published_at""",
                        [(f["account_id"], f["display_name"], f["region"], f["segment"], f["credit_vnd"], f["confirmed_orders"],
                          f["confirmed_total_vnd"], f["open_requests"], v, published_at) for f in facts])
        cur.execute("DELETE FROM serving.account_features WHERE account_id <> ALL(%s)", [[f["account_id"] for f in facts]])
        deleted = cur.rowcount
    bstate = lake.get_json("manifests/bronze_state.json", {}) or {}
    manifest = {"gold_version": v, "region_summary_version": lake.version("gold/region_summary"),
                "published_at": published_at.isoformat(), "rows": len(facts),
                "cdc_delay_seconds": bstate.get("cdc_delay_seconds"), "airflow_run_id": run_id,
                "confirmed_total_definition": "tổng amount_vnd của đơn status IN (confirmed, paid)"}
    lake.put_json("manifests/latest.json", manifest)
    GOLD_VERSION.set(v)
    PUBLISHED.set(published_at.timestamp())
    lake.lineage("publish", "COMPLETE", run_id, inputs=["gold/account_facts"], outputs=["serving.account_features", "manifests/latest.json"],
                 row_count=len(facts))
    return {"changed": True, "gold_version": v, "rows": len(facts), "deleted_from_serving": deleted}


# ============================================================== documents -> Qdrant
def step_docs_bronze(run_id: str) -> dict:
    lake.lineage("docs_bronze", "START", run_id, inputs=[DOCS_FILE], outputs=["bronze/documents"])
    docs = json.load(open(DOCS_FILE, encoding="utf-8"))
    b = lake.read("bronze/documents")
    state, seq = {}, 0
    if b is not None and b.num_rows:
        for r in sorted(b.to_pylist(), key=lambda x: x["seq"]):
            state[r["doc_id"]] = (r["op"], r["revision"])
            seq = max(seq, r["seq"])
    rows, now = [], lake.now()
    present = set()
    for d in docs:
        did = d.get("id")
        present.add(did)
        rev = hashlib.sha256(json.dumps(d, ensure_ascii=False, sort_keys=True).encode()).hexdigest()[:16]
        if state.get(did) != ("u", rev):
            seq += 1
            rows.append({"seq": seq, "doc_id": did, "op": "u", "revision": rev, "doc_json": json.dumps(d, ensure_ascii=False), "ingested_at": now})
    for did, (op, rev) in state.items():
        if op != "d" and did not in present:
            seq += 1
            rows.append({"seq": seq, "doc_id": did, "op": "d", "revision": rev, "doc_json": None, "ingested_at": now})
    BRONZE_HEARTBEAT.set(_now_s())
    if not rows:
        lake.lineage("docs_bronze", "COMPLETE", run_id, inputs=[DOCS_FILE], outputs=["bronze/documents"], row_count=0)
        # Tự lành: nguồn không đổi nhưng Qdrant lệch (vd. lần embed trước lỗi) -> vẫn chạy tiếp silver/contract/embed
        want = sum(1 for _, (op, _) in state.items() if op != "d")
        have = _qdrant_count()
        if have != want:
            return {"changed": True, "rows": 0, "reason": f"Qdrant có {have} điểm, Silver cần {want}: embed lại"}
        return {"changed": False, "rows": 0}
    v = lake.write("bronze/documents", _arrow(rows, DOC_BRONZE_SCHEMA), "append")
    lake.lineage("docs_bronze", "COMPLETE", run_id, inputs=[DOCS_FILE], outputs=["bronze/documents"], row_count=len(rows))
    return {"changed": True, "rows": len(rows), "version": v}


def step_docs_silver(run_id: str) -> dict:
    lake.lineage("docs_silver", "START", run_id, inputs=["bronze/documents"], outputs=["silver/documents"])
    b = lake.read("bronze/documents")
    rows = []
    if b is not None and b.num_rows:
        for op, rev, dj in _ddb(b=b).execute("""SELECT op, revision, doc_json FROM (
                SELECT *, row_number() OVER (PARTITION BY doc_id ORDER BY seq DESC) rn FROM b) WHERE rn=1 AND op<>'d' ORDER BY doc_id""").fetchall():
            d = json.loads(dj)
            rows.append({"doc_id": d.get("id"), "title": d.get("title"), "category": d.get("category"), "min_role": d.get("min_role"),
                         "content": d.get("content"), "revision": rev})
    v = lake.write("silver/documents", _arrow(rows, [(c, pa.string()) for c in DOC_COLS]), "overwrite")
    lake.lineage("docs_silver", "COMPLETE", run_id, inputs=["bronze/documents"], outputs=["silver/documents"], row_count=len(rows))
    return {"changed": True, "rows": len(rows), "version": v}


def step_docs_contract(run_id: str) -> dict:
    lake.lineage("docs_contract", "START", run_id, inputs=["silver/documents"], outputs=["contracts"])
    r = _contract(run_id, ["documents"], {"documents": lake.read("silver/documents")}, "docs_contract")
    if r["failed"]:
        lake.lineage("docs_contract", "FAIL", run_id, inputs=["silver/documents"], outputs=["contracts"],
                     error=", ".join(f["check"] for f in r["failed"]))
        raise HTTPException(422, {"message": "Tài liệu vi phạm data contract",
                                  "failed": [{k: f[k] for k in ("dataset", "check", "violations")} for f in r["failed"]]})
    lake.lineage("docs_contract", "COMPLETE", run_id, inputs=["silver/documents"], outputs=["contracts"], row_count=r["report"]["checks"])
    return {"ok": True, "checks": r["report"]["checks"]}


def _qdrant(method: str, path: str, **kw):
    r = httpx.request(method, f"{QDRANT_URL}{path}", headers={"api-key": QDRANT_KEY}, timeout=60, **kw)
    if r.status_code >= 400 and not (method == "GET" and r.status_code == 404):
        raise RuntimeError(f"Qdrant {method} {path} -> {r.status_code} {r.text[:300]}")
    return r


def _qdrant_count() -> int:
    try:
        r = _qdrant("GET", "/collections/docs")
        return 0 if r.status_code == 404 else int(r.json()["result"].get("points_count") or 0)
    except Exception:  # noqa: BLE001
        return -1


def embed(texts: list[str]) -> list[list[float]]:
    if not LITELLM_KEY:
        raise RuntimeError("thiếu LITELLM_KEY cho pipeline (chạy scripts/litellm-keys.sh rồi tạo lại container)")
    out = []
    for i in range(0, len(texts), 16):
        r = httpx.post(f"{LITELLM_URL}/v1/embeddings", headers={"Authorization": f"Bearer {LITELLM_KEY}"},
                       json={"model": "embed", "input": texts[i:i + 16]}, timeout=120)
        r.raise_for_status()
        vecs = [d["embedding"] for d in sorted(r.json()["data"], key=lambda d: d["index"])]
        if any(len(v) != EMBED_DIM for v in vecs):
            raise RuntimeError(f"embedding sai số chiều: {[len(v) for v in vecs][:3]} (cần {EMBED_DIM})")
        out.extend(vecs)
    return out


def point_id(doc_id: str) -> int:
    return int(hashlib.sha1(doc_id.encode()).hexdigest()[:15], 16)


def step_docs_embed(run_id: str) -> dict:
    lake.lineage("docs_embed", "START", run_id, inputs=["silver/documents"], outputs=["qdrant/docs"])
    if _qdrant("GET", "/collections/docs").status_code == 404:
        _qdrant("PUT", "/collections/docs", json={"vectors": {"size": EMBED_DIM, "distance": "Cosine"}})
        for f in ("doc_id", "category", "min_role"):
            _qdrant("PUT", "/collections/docs/index", json={"field_name": f, "field_schema": "keyword"})
    docs = lake.read("silver/documents").to_pylist()
    vecs = embed([f"{d['title']}\n{d['content']}" for d in docs])
    points = [{"id": point_id(d["doc_id"]), "vector": v, "payload": d} for d, v in zip(docs, vecs)]
    for i in range(0, len(points), 64):
        _qdrant("PUT", "/collections/docs/points?wait=true", json={"points": points[i:i + 64]})
    keep = {p["id"] for p in points}
    stale, offset = [], None
    while True:
        body = {"limit": 256, "with_payload": False, "with_vector": False}
        if offset is not None:
            body["offset"] = offset
        res = _qdrant("POST", "/collections/docs/points/scroll", json=body).json()["result"]
        stale += [p["id"] for p in res["points"] if p["id"] not in keep]
        offset = res.get("next_page_offset")
        if offset is None:
            break
    if stale:
        _qdrant("POST", "/collections/docs/points/delete?wait=true", json={"points": stale})
    lake.lineage("docs_embed", "COMPLETE", run_id, inputs=["silver/documents"], outputs=["qdrant/docs"], row_count=len(points))
    return {"changed": True, "upserted": len(points), "deleted": len(stale), "dim": EMBED_DIM}


STEP_FUNCS = {"bronze": step_bronze, "silver": step_silver, "contract": step_contract, "gold": step_gold, "publish": step_publish,
              "docs_bronze": step_docs_bronze, "docs_silver": step_docs_silver, "docs_contract": step_docs_contract,
              "docs_embed": step_docs_embed}


# ============================================================== HTTP
@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/steps/{step}", dependencies=[Depends(auth)])
def run_step(step: str, body: StepBody = StepBody()):
    fn = STEP_FUNCS.get(step)
    if not fn:
        raise HTTPException(404, f"unknown step {step}")
    t0 = time.time()
    with _lock:
        try:
            res = fn(body.airflow_run_id)
            STEPS.labels(step, "ok").inc()
        except HTTPException as e:
            STEPS.labels(step, "failed" if e.status_code == 422 else "error").inc()
            log.warning("step %s -> %s %s", step, e.status_code, e.detail)
            return JSONResponse(status_code=e.status_code, content=e.detail if isinstance(e.detail, dict) else {"message": e.detail})
        except Exception as e:  # noqa: BLE001
            STEPS.labels(step, "error").inc()
            log.exception("step %s lỗi", step)
            try:
                lake.lineage(step, "FAIL", body.airflow_run_id, error=e)
            except Exception:  # noqa: BLE001
                pass
            return JSONResponse(status_code=500, content={"message": f"{type(e).__name__}: {e}"[:500]})
    res["step"], res["seconds"] = step, round(time.time() - t0, 3)
    log.info("step %s ok %s", step, {k: v for k, v in res.items() if k != "tables"})
    return res


def _published():
    m = lake.get_json("manifests/latest.json")
    if not m:
        raise HTTPException(404, "Gold chưa được công bố")
    return m


@app.get("/publication", dependencies=[Depends(auth)])
def publication():
    return _published()


@app.get("/facts/{account_id}", dependencies=[Depends(auth)])
def facts(account_id: str):
    m = _published()
    t = lake.read("gold/account_facts", version=m["gold_version"])
    rows = _ddb(f=t).execute("SELECT * FROM f WHERE account_id = ?", [account_id]).fetch_arrow_table().to_pylist()
    if not rows:
        raise HTTPException(404, f"không có {account_id} trong Gold v{m['gold_version']}")
    return {**rows[0], "gold_version": m["gold_version"], "published_at": m["published_at"]}


@app.get("/gold/account_facts", dependencies=[Depends(auth)])
def gold_facts(limit: int = 50, region: str | None = None, segment: str | None = None):
    m = _published()
    t = lake.read("gold/account_facts", version=m["gold_version"])
    q, p = "SELECT * FROM f WHERE 1=1", []
    if region:
        q, p = q + " AND region = ?", p + [region]
    if segment:
        q, p = q + " AND segment = ?", p + [segment]
    rows = _ddb(f=t).execute(q + f" ORDER BY account_id LIMIT {max(1, min(limit, 500))}", p).fetch_arrow_table().to_pylist()
    return {"gold_version": m["gold_version"], "rows": rows}


@app.get("/gold/region_summary", dependencies=[Depends(auth)])
def gold_region():
    m = _published()
    t = lake.read("gold/region_summary", version=m.get("region_summary_version"))
    return {"gold_version": m["gold_version"], "rows": t.to_pylist()}


@app.get("/tables", dependencies=[Depends(auth)])
def tables():
    out = {}
    for p in ["bronze/cdc", "silver/accounts", "silver/orders", "silver/credit_requests", "gold/account_facts", "gold/region_summary",
              "bronze/documents", "silver/documents", "quarantine/contract", "quarantine/envelope"]:
        v = lake.version(p)
        out[p] = None if v is None else {"version": v, "rows": lake.read(p).num_rows}
    return out


@app.get("/lineage/events", dependencies=[Depends(auth)])
def lineage_events(limit: int = 20):
    files = lake.list_json("lineage/")[-max(1, min(limit, 200)):]
    return {"events": [lake.get_json(f) for f in files]}


@app.get("/contracts/latest", dependencies=[Depends(auth)])
def contracts_latest(limit: int = 5):
    files = lake.list_json("contracts/")[-max(1, min(limit, 50)):]
    return {"reports": [lake.get_json(f) for f in files]}


@app.get("/search", dependencies=[Depends(auth)])
def search(q: str, role: str = "viewer", top_k: int = 4):
    """Tìm kiếm ngữ nghĩa (để tự kiểm CP3; mcp-knowledge là đường chính thức). Lọc vai trò TRONG truy vấn Qdrant."""
    allowed = {"viewer": ["viewer"], "analyst": ["viewer", "analyst"], "admin": ["viewer", "analyst", "admin"],
               "research": ["viewer", "analyst"]}.get(role, ["viewer"])
    vec = embed([q])[0]
    r = _qdrant("POST", "/collections/docs/points/search", json={
        "vector": vec, "limit": top_k, "with_payload": ["doc_id", "title", "category", "min_role"],
        "filter": {"must": [{"key": "min_role", "match": {"any": allowed}}]}}).json()
    return {"query": q, "role": role, "hits": [{"score": round(h["score"], 4), **h["payload"]} for h in r["result"]]}
