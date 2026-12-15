"""mcp-actions: thao tác GHI có kiểm soát. create_credit_request idempotent theo idempotency_key."""
import hashlib
import re

import psycopg
from mcp.server.fastmcp import Context
from prometheus_client import Counter
from psycopg.rows import dict_row

from common.mcpkit import build_app, env, guard, make_server

S = "mcp-actions"
DSN = env("APP_DSN")
MAX_VND = 5_000_000_000
WRITES = Counter("day28_credit_requests_total", "Yêu cầu nâng hạn mức", ["result"])

mcp = make_server(S, "Hành động ghi vào ERP. Chỉ gọi sau khi người có quyền đã duyệt.")


def request_id_for(key: str) -> str:
    """R-<số> suy ra xác định từ idempotency_key (10 chữ số, không trùng dải seed R-5xxxx)."""
    return f"R-{1_000_000_000 + int(hashlib.sha256(key.encode()).hexdigest()[:12], 16) % 9_000_000_000}"


@mcp.tool()
def create_credit_request(ctx: Context, account_id: str, requested_vnd: int, reason: str, idempotency_key: str) -> dict:
    """Tạo yêu cầu nâng hạn mức tín dụng trong ERP (trạng thái submitted). IDEMPOTENT: cùng idempotency_key -> cùng request_id,
    không tạo dòng mới (idempotent_replay=true). Chỉ dùng khi người dùng nêu rõ mã khách C-xxxx, số tiền và lý do, và đã được duyệt.
    Tham số: account_id (C-xxxx, phải tồn tại), requested_vnd (0 < số tiền <= 5.000.000.000), reason (không rỗng),
    idempotency_key (8-80 ký tự). Quyền: CHỈ analyst, admin."""
    guard(S, ctx, "create_credit_request")
    acc = (account_id or "").strip().upper()
    if not re.fullmatch(r"C-\d+", acc):
        return {"error": "account_id phải có dạng C-<số>"}
    try:
        amount = int(requested_vnd)
    except (TypeError, ValueError):
        return {"error": "requested_vnd phải là số nguyên VND"}
    if not 0 < amount <= MAX_VND:
        return {"error": f"requested_vnd phải trong (0, {MAX_VND}]"}
    if not reason or not reason.strip():
        return {"error": "thiếu lý do"}
    key = (idempotency_key or "").strip()
    if not 8 <= len(key) <= 80:
        return {"error": "idempotency_key phải dài 8-80 ký tự"}
    rid = request_id_for(key)
    with psycopg.connect(DSN, row_factory=dict_row, connect_timeout=10) as c:
        if not c.execute("SELECT 1 FROM crm.accounts WHERE id = %s", [acc]).fetchone():
            WRITES.labels("unknown_account").inc()
            return {"error": f"tài khoản {acc} không tồn tại"}
        row = c.execute("""INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                           VALUES (%s, %s, %s, %s, 'submitted', %s, now()) ON CONFLICT DO NOTHING RETURNING id, status""",
                        [rid, acc, amount, reason.strip()[:500], key]).fetchone()
        if row:
            WRITES.labels("created").inc()
            return {"request_id": row["id"], "status": row["status"], "created": True, "idempotent_replay": False}
        ex = c.execute("SELECT id, status, account_id, requested_vnd FROM erp.credit_requests WHERE idempotency_key = %s", [key]).fetchone()
    if not ex:
        WRITES.labels("conflict").inc()
        return {"error": "xung đột mã yêu cầu, hãy dùng idempotency_key khác"}
    WRITES.labels("replay").inc()
    return {"request_id": ex["id"], "status": ex["status"], "created": False, "idempotent_replay": True}


app = build_app(mcp)
