"""Sinh dashboard Grafana (14 panel) -> observability/grafana/dashboards/day28.json"""
import json
import os

P = [  # (tiêu đề, kiểu, biểu thức PromQL, đơn vị)
    ("Target up/down", "stat", "sum(up)", "none"),
    ("Target theo job", "table", "up", "none"),
    ("Chat theo kết quả (rate 5m)", "timeseries", "sum by (outcome) (rate(day28_agent_chats_total[5m]))", "reqps"),
    ("Độ trễ chat p95 (agent)", "timeseries", "day28:agent_latency_p95:5m", "s"),
    ("Độ trễ LiteLLM p95", "timeseries", "histogram_quantile(0.95, sum by (le) (rate(litellm_request_total_latency_metric_bucket[5m])))", "s"),
    ("Tỷ lệ chat thành công 1h (SLO 99%)", "stat", "day28:agent_availability:ratio_1h", "percentunit"),
    ("Chi phí LLM (USD, LiteLLM)", "stat", "sum(litellm_spend_metric_total)", "currencyUSD"),
    ("Token vào/ra", "timeseries", "sum by (type) (rate(litellm_total_tokens_metric_total[5m])) or sum(rate(litellm_input_tokens_metric_total[5m]))", "short"),
    ("Gọi tool theo tên", "timeseries", "sum by (tool) (rate(day28_agent_tool_calls_total[5m]))", "ops"),
    ("Tool bị từ chối theo vai trò", "timeseries", "sum by (tool, role) (increase(day28_agent_tool_denied_total[15m])) + 0 or sum by (tool, role) (increase(day28_mcp_tool_denied_total[15m]))", "short"),
    ("Phiên bản Gold đã công bố", "stat", "max(day28_pipeline_gold_version)", "none"),
    ("Độ tươi: giây từ nhịp tim bronze", "stat", "time() - max(day28_pipeline_bronze_heartbeat_seconds)", "s"),
    ("Độ trễ CDC (giây)", "timeseries", "max(day28_pipeline_cdc_delay_seconds)", "s"),
    ("Bước pipeline theo kết quả", "timeseries", "sum by (step, outcome) (increase(day28_pipeline_steps_total[10m]))", "short"),
    ("Sandbox theo kết quả", "timeseries", "sum by (outcome) (increase(day28_sandbox_runs_total[15m]))", "short"),
    ("A2A task theo kết quả", "stat", "sum by (outcome) (day28_a2a_tasks_total)", "none"),
]

panels = []
for i, (title, kind, expr, unit) in enumerate(P):
    panels.append({
        "id": i + 1, "title": title, "type": kind, "datasource": {"type": "prometheus", "uid": "prom"},
        "gridPos": {"x": (i % 3) * 8, "y": (i // 3) * 7, "w": 8, "h": 7},
        "targets": [{"refId": "A", "expr": expr, "datasource": {"type": "prometheus", "uid": "prom"},
                     **({"format": "table", "instant": True} if kind == "table" else {})}],
        "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}} if kind == "stat" else {},
    })

dash = {"uid": "day28", "title": "Day 28 · Trợ lý dữ liệu nội bộ", "schemaVersion": 39, "version": 1, "refresh": "30s",
        "time": {"from": "now-1h", "to": "now"}, "tags": ["day28"], "panels": panels}
out = os.path.join(os.path.dirname(__file__), "dashboards", "day28.json")
os.makedirs(os.path.dirname(out), exist_ok=True)
json.dump(dash, open(out, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print(f"{len(panels)} panel -> {out}")
