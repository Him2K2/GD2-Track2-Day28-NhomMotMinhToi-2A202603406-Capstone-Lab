"""Tự kiểm CP4 (chạy TRONG container svc-base trên mạng agents-net/core-net). In [PASS]/[FAIL]."""
import asyncio
import json
import os
import time
import uuid

import httpx
import jwt
import psycopg
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

from common import auth

SERVERS = {"mcp-data": "http://mcp-data:8000/mcp", "mcp-knowledge": "http://mcp-knowledge:8000/mcp",
           "mcp-actions": "http://mcp-actions:8000/mcp"}
REQUIRED = {"describe_dataset", "read_crm", "read_erp", "query_gold", "get_lineage", "search_documents", "get_document",
            "create_credit_request"}
LITELLM = "http://litellm:4000"
A2A = "http://research-agent:8000"
P = {"pass": 0, "fail": 0}


def ok(m):
    P["pass"] += 1
    print(f"[PASS] {m}")


def bad(m):
    P["fail"] += 1
    print(f"[FAIL] {m}")


def payload(res):
    if res.structuredContent:
        sc = res.structuredContent
        return sc.get("result", sc)
    t = "\n".join(getattr(c, "text", "") for c in res.content or [])
    try:
        return json.loads(t)
    except json.JSONDecodeError:
        return t


async def session_call(url, token, tool=None, args=None, extra_headers=None):
    h = {"Authorization": f"Bearer {token}"} if token else {}
    h.update(extra_headers or {})
    async with streamablehttp_client(url, headers=h, timeout=60) as (r, w, _):
        async with ClientSession(r, w) as s:
            await s.initialize()
            if tool is None:
                return (await s.list_tools()).tools
            return await s.call_tool(tool, args or {})


async def main():
    analyst = auth.issue("analyst", "analyst")
    viewer = auth.issue("viewer", "viewer")
    research = auth.issue("research-agent", "research", ttl=120)

    print("## 1. tools/list (JWT analyst)")
    names = set()
    for srv, url in SERVERS.items():
        tools = await session_call(url, analyst)
        print(f"{srv}: {[t.name for t in tools]}")
        names |= {t.name for t in tools}
    print(f"tổng {len(names)} công cụ")
    ok(f"đủ {len(REQUIRED)} công cụ bắt buộc") if REQUIRED <= names else bad(f"thiếu {REQUIRED - names}")

    print("\n## 2. JWT: thiếu / sai / alg=none / hết hạn -> 401 ở lớp HTTP")
    async with httpx.AsyncClient(timeout=20) as c:
        init = {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                                                                                 "clientInfo": {"name": "cp4", "version": "1"}}}
        hdr = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
        none_tok = jwt.encode({"iss": "vin-day28", "sub": "x", "role": "admin", "iat": int(time.time()), "exp": int(time.time()) + 600},
                              key="", algorithm="none")
        expired = jwt.encode({"iss": "vin-day28", "sub": "x", "role": "admin", "iat": 1, "exp": 2}, os.environ["JWT_SECRET"], algorithm="HS256")
        wrong = jwt.encode({"iss": "vin-day28", "sub": "x", "role": "admin", "iat": int(time.time()), "exp": int(time.time()) + 600},
                           "sai-bi-mat-0123456789abcdef", algorithm="HS256")
        codes = {}
        for label, tok in [("không token", None), ("alg=none", none_tok), ("hết hạn", expired), ("sai chữ ký", wrong)]:
            h = dict(hdr, **({"Authorization": f"Bearer {tok}"} if tok else {}))
            r = await c.post(SERVERS["mcp-data"], json=init, headers=h)
            codes[label] = r.status_code
        print(codes)
        ok("mọi token không hợp lệ bị 401") if set(codes.values()) == {401} else bad(f"mã trả về {codes}")

    print("\n## 3. Ma trận quyền gọi MCP TRỰC TIẾP (không qua backend)")
    matrix = [("viewer", viewer, "mcp-data", "read_erp", {"account_id": "C-1001", "kind": "orders"}, False),
              ("viewer", viewer, "mcp-data", "read_crm", {"account_id": "C-1001"}, True),
              ("viewer", viewer, "mcp-data", "query_gold", {"account_id": "C-1001"}, True),
              ("viewer", viewer, "mcp-actions", "create_credit_request",
               {"account_id": "C-1001", "requested_vnd": 1000000, "reason": "thử", "idempotency_key": "viewer-try-0001"}, False),
              ("analyst", analyst, "mcp-data", "read_erp", {"account_id": "C-1001", "kind": "orders", "limit": 3}, True),
              ("research", research, "mcp-data", "read_crm", {"account_id": "C-1001"}, False),
              ("research", research, "mcp-knowledge", "search_documents", {"query": "trần hạn mức", "top_k": 2}, True)]
    all_ok = True
    for role, tok, srv, tool, args, expect in matrix:
        res = await session_call(SERVERS[srv], tok, tool, args)
        allowed = not res.isError
        text = json.dumps(payload(res), ensure_ascii=False)[:160]
        print(f"{role:8} {tool:22} -> {'cho phép' if allowed else 'TỪ CHỐI'} | {text}")
        all_ok &= (allowed == expect)
    ok("ma trận quyền đúng ở MCP trực tiếp (viewer bị từ chối read_erp, create_credit_request)") if all_ok else bad("ma trận quyền sai")

    print("\n## 4. create_credit_request idempotent (cùng key 2 lần -> 1 dòng)")
    key = f"cp4-idem-{uuid.uuid4().hex[:12]}"
    args = {"account_id": "C-1003", "requested_vnd": 250000000, "reason": "CP4 kiểm thử idempotency", "idempotency_key": key}
    r1 = payload(await session_call(SERVERS["mcp-actions"], analyst, "create_credit_request", args))
    r2 = payload(await session_call(SERVERS["mcp-actions"], analyst, "create_credit_request", args))
    print("lần 1:", r1)
    print("lần 2:", r2)
    with psycopg.connect(os.environ["APP_DSN"]) as c:
        n = c.execute("select count(*) from erp.credit_requests where idempotency_key=%s", [key]).fetchone()[0]
    print(f"số dòng với key này: {n}")
    ok("cùng request_id, đúng 1 dòng, lần 2 idempotent_replay=true") if (
        r1.get("request_id") == r2.get("request_id") and n == 1 and r1.get("created") and r2.get("idempotent_replay")) else bad("idempotency sai")
    bad_args = payload(await session_call(SERVERS["mcp-actions"], analyst, "create_credit_request",
                                          dict(args, requested_vnd=6_000_000_000, idempotency_key=f"{key}-x")))
    nf = payload(await session_call(SERVERS["mcp-actions"], analyst, "create_credit_request",
                                    dict(args, account_id="C-999999", idempotency_key=f"{key}-y")))
    print("vượt 5 tỷ:", bad_args, "| khách không tồn tại:", nf)
    ok("kiểm tra tham số (>5 tỷ, khách lạ) trả lỗi") if "error" in bad_args and "error" in nf else bad("không kiểm tham số")

    print("\n## 5. LiteLLM /mcp chuyển tiếp JWT người dùng")
    lk = os.environ.get("LITELLM_KEY_AGENT", "")
    try:
        tools = await session_call(f"{LITELLM}/mcp/", lk, extra_headers={"x-mcp-mcp_data-authorization": f"Bearer {viewer}"})
        tnames = [t.name for t in tools]
        print("tools qua gateway:", tnames)
        erp = [t for t in tnames if t.endswith("read_erp")]
        crm = [t for t in tnames if t.endswith("read_crm")]
        r_crm = await session_call(f"{LITELLM}/mcp/", lk, crm[0], {"account_id": "C-1001"},
                                   extra_headers={"x-mcp-mcp_data-authorization": f"Bearer {viewer}"})
        r_erp = await session_call(f"{LITELLM}/mcp/", lk, erp[0], {"account_id": "C-1001"},
                                   extra_headers={"x-mcp-mcp_data-authorization": f"Bearer {viewer}"})
        print("viewer read_crm qua gateway:", str(payload(r_crm))[:160])
        print("viewer read_erp qua gateway:", str(payload(r_erp))[:200], "isError=", r_erp.isError)
        ok("gateway /mcp chuyển tiếp JWT: MCP server tự kiểm và từ chối viewer") if (
            not r_crm.isError and r_erp.isError and "403" in str(payload(r_erp))) else bad("gateway không chuyển tiếp đúng JWT")
    except Exception as e:  # noqa: BLE001
        bad(f"gateway /mcp lỗi: {type(e).__name__}: {e}")

    print("\n## 6. A2A research-agent")
    async with httpx.AsyncClient(timeout=120) as c:
        card = await c.get(f"{A2A}/.well-known/agent-card.json")
        cj = card.json()
        print("agent card (không token):", card.status_code, {k: cj.get(k) for k in ("name", "url", "version")},
              [s["id"] for s in cj.get("skills", [])])
        ok("agent card công khai") if card.status_code == 200 and cj.get("skills") else bad("agent card")
        msg = {"jsonrpc": "2.0", "id": "1", "method": "message/send", "params": {"message": {
            "role": "user", "messageId": str(uuid.uuid4()), "parts": [{"kind": "text", "text": "Trần hạn mức tín dụng theo từng phân khúc là bao nhiêu?"}]}}}
        r0 = await c.post(f"{A2A}/", json=msg)
        print("gửi tác vụ không token:", r0.status_code)
        ok("gửi tác vụ cần token (401)") if r0.status_code == 401 else bad(f"không token -> {r0.status_code}")
        before = None
        with psycopg.connect(os.environ["APP_DSN"]) as pc:
            before = pc.execute("select count(*) from erp.credit_requests").fetchone()[0]
        r = await c.post(f"{A2A}/", json=msg, headers={"Authorization": f"Bearer {os.environ['A2A_TOKEN']}"})
        task = r.json().get("result", {})
        arts = {a["name"]: " ".join(p.get("text", "") for p in a["parts"]) for a in task.get("artifacts", [])}
        hist = [" ".join(p.get("text", "") for p in m.get("parts", [])) for m in task.get("history", []) if m.get("role") == "agent"]
        print("trạng thái:", task.get("status", {}).get("state"), "| các bước:", hist)
        print("answer:", arts.get("answer"))
        print("sources:", arts.get("sources"))
        with psycopg.connect(os.environ["APP_DSN"]) as pc:
            after = pc.execute("select count(*) from erp.credit_requests").fetchone()[0]
        good = (task.get("status", {}).get("state") == "completed" and "DOC-CREDIT-02" in (arts.get("sources") or "")
                and "400" in (arts.get("answer") or "") and before == after)
        ok("A2A completed, trích DOC-CREDIT-02, đúng trần, không tạo yêu cầu hạn mức") if good else bad("A2A sai")

    print(f"\n== Tổng: PASS={P['pass']} FAIL={P['fail']}")


asyncio.run(main())
