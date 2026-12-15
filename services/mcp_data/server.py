"""mcp-data: công cụ CHỈ ĐỌC dữ liệu CRM/ERP (Postgres, vai trò agent_app) và Gold (qua API pipeline)."""
import httpx
import psycopg
from mcp.server.fastmcp import Context
from psycopg.rows import dict_row

from common.mcpkit import Forbidden, build_app, env, guard, make_server

S = "mcp-data"
DSN = env("APP_DSN")
PIPELINE = env("PIPELINE_URL", "http://pipeline:8000")
PTOKEN = env("PIPELINE_TOKEN")

mcp = make_server(S, "Dữ liệu khách hàng (CRM), đơn hàng/yêu cầu hạn mức (ERP) và số liệu Gold đã công bố. Chỉ đọc.")

DATASETS = {
    "crm.accounts": "Khách hàng: id (C-xxxx), display_name, region, segment (sme|mid|enterprise), status, credit_vnd (hạn mức tín dụng VND).",
    "erp.orders": "Đơn hàng: id (O-xxxx), account_id, amount_vnd, status (draft|confirmed|paid).",
    "erp.credit_requests": "Yêu cầu nâng hạn mức: id (R-xxxx), account_id, requested_vnd, reason, status (submitted|approved|rejected).",
    "gold.account_facts": "Gold mỗi khách: credit_vnd, confirmed_orders, confirmed_total_vnd (doanh thu xác nhận = đơn confirmed+paid), "
                          "paid_orders, open_requests; luôn kèm gold_version.",
    "gold.region_summary": "Gold theo vùng: accounts, total_credit_vnd, confirmed_total_vnd, open_requests.",
}


def _q(sql: str, params: list) -> list[dict]:
    with psycopg.connect(DSN, row_factory=dict_row, connect_timeout=10) as c:
        return c.execute(sql, params).fetchall()


def _pipeline(path: str, params: dict | None = None):
    r = httpx.get(f"{PIPELINE}{path}", params=params, headers={"Authorization": f"Bearer {PTOKEN}"}, timeout=30)
    if r.status_code == 404:
        return {"error": r.json().get("detail", "không tìm thấy")}
    r.raise_for_status()
    return r.json()


def _limit(n) -> int:
    try:
        return max(1, min(int(n or 20), 100))
    except (TypeError, ValueError):
        return 20


@mcp.tool()
def describe_dataset(ctx: Context, name: str | None = None) -> dict:
    """Mô tả các bộ dữ liệu có thể truy vấn (tên, ý nghĩa cột). Dùng khi cần biết có dữ liệu gì trước khi tra cứu.
    Tham số: name (tùy chọn, ví dụ 'crm.accounts'). Quyền: mọi vai trò."""
    guard(S, ctx, "describe_dataset")
    if name:
        if name not in DATASETS:
            return {"error": f"không có dataset {name}", "datasets": list(DATASETS)}
        return {"name": name, "description": DATASETS[name]}
    return {"datasets": [{"name": k, "description": v} for k, v in DATASETS.items()]}


@mcp.tool()
def read_crm(ctx: Context, account_id: str | None = None, region: str | None = None, segment: str | None = None,
             limit: int = 20) -> dict:
    """Tra cứu khách hàng trong CRM: tên, vùng, phân khúc, trạng thái, HẠN MỨC TÍN DỤNG hiện tại (credit_vnd).
    Dùng cho câu hỏi 'hạn mức của C-xxxx', thông tin khách. Tham số: account_id (C-xxxx), region, segment, limit<=100.
    Quyền: viewer, analyst, admin."""
    guard(S, ctx, "read_crm")
    sql, p = "SELECT id, display_name, region, segment, status, credit_vnd, updated_at FROM crm.accounts WHERE true", []
    if account_id:
        sql, p = sql + " AND id = %s", p + [account_id.strip().upper()]
    if region:
        sql, p = sql + " AND region = %s", p + [region]
    if segment:
        sql, p = sql + " AND segment = %s", p + [segment]
    rows = _q(sql + " ORDER BY id LIMIT %s", p + [_limit(limit)])
    return {"source": "crm.accounts", "count": len(rows), "rows": rows}


@mcp.tool()
def read_erp(ctx: Context, account_id: str | None = None, kind: str = "orders", status: str | None = None,
             limit: int = 20) -> dict:
    """Đọc ERP: kind='orders' (đơn hàng) hoặc kind='credit_requests' (yêu cầu nâng hạn mức) của một khách.
    Tham số: account_id (C-xxxx), kind, status, limit<=100. Quyền: CHỈ analyst, admin (viewer bị từ chối)."""
    guard(S, ctx, "read_erp")
    if kind not in ("orders", "credit_requests"):
        return {"error": "kind phải là orders hoặc credit_requests"}
    cols = ("id, account_id, amount_vnd, status, updated_at" if kind == "orders"
            else "id, account_id, requested_vnd, reason, status, updated_at")
    sql, p = f"SELECT {cols} FROM erp.{kind} WHERE true", []
    if account_id:
        sql, p = sql + " AND account_id = %s", p + [account_id.strip().upper()]
    if status:
        sql, p = sql + " AND status = %s", p + [status]
    rows = _q(sql + " ORDER BY updated_at DESC LIMIT %s", p + [_limit(limit)])
    summary = _q(f"SELECT status, count(*) n FROM erp.{kind} WHERE account_id = %s GROUP BY 1 ORDER BY 1",
                 [account_id.strip().upper()]) if account_id else []
    return {"source": f"erp.{kind}", "count": len(rows), "rows": rows, "status_summary": summary}


@mcp.tool()
def query_gold(ctx: Context, view: str = "account_facts", account_id: str | None = None) -> dict:
    """Số liệu tổng hợp đã CÔNG BỐ ở tầng Gold, luôn kèm gold_version (phải nêu trong câu trả lời).
    view='account_facts' (mỗi khách: credit_vnd, confirmed_orders, confirmed_total_vnd = doanh thu xác nhận, open_requests)
    hoặc view='region_summary' (theo vùng). Tham số: account_id (C-xxxx) cho account_facts. Quyền: viewer, analyst, admin."""
    guard(S, ctx, "query_gold")
    if view == "region_summary":
        return {"view": view, **_pipeline("/gold/region_summary")}
    if view != "account_facts":
        return {"error": "view phải là account_facts hoặc region_summary"}
    if account_id:
        return {"view": view, "row": _pipeline(f"/facts/{account_id.strip().upper()}")}
    return {"view": view, **_pipeline("/gold/account_facts", {"limit": 20})}


@mcp.tool()
def get_lineage(ctx: Context, limit: int = 10) -> dict:
    """Nguồn gốc dữ liệu: phiên bản Gold đang công bố (gold_version, published_at, độ trễ CDC) và các sự kiện OpenLineage gần nhất.
    Dùng khi được hỏi 'dữ liệu lấy từ phiên bản nào'. Quyền: viewer, analyst, admin."""
    guard(S, ctx, "get_lineage")
    pub = _pipeline("/publication")
    ev = _pipeline("/lineage/events", {"limit": _limit(limit)}).get("events", [])
    return {"publication": pub,
            "events": [{"job": e["job"]["name"], "type": e["eventType"], "time": e["eventTime"],
                        "outputs": [(o["name"], o.get("outputFacets", {}).get("outputStatistics", {}).get("rowCount")) for o in e["outputs"]]}
                       for e in ev]}


app = build_app(mcp)
_ = Forbidden
