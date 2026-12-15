# Capstone Day 28 · Trợ lý dữ liệu nội bộ (bài làm)

Trợ lý tiếng Việt cho nhà phân phối thiết bị văn phòng: trả lời về khách hàng, đơn hàng, hạn mức tín dụng và chính sách nội bộ
bằng **dữ liệu thật** (CRM/ERP → Debezium CDC → Kafka → Delta Bronze/Silver/Gold trên MinIO), có **phân quyền 2 lớp** (JWT ở
backend và ở từng MCP server), **duyệt người** trước khi ghi ERP, sandbox Python cứng hóa, A2A research agent, metrics + SLO
(Prometheus/Grafana) và trace (Langfuse). Chạy hoàn toàn bằng Docker Compose trên laptop.

![Tổng quan kiến trúc](assets/diagrams/overview.png)

Đặc tả gốc: [docs/](docs/), [guides/PHASES.md](guides/PHASES.md), [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md), [RUBRIC.md](RUBRIC.md).
Báo cáo: [submission/REPORT.md](submission/REPORT.md). Tiến độ + lỗi đã gặp: [PROGRESS.md](PROGRESS.md). Bằng chứng: [evidence/](evidence/).

## Chạy từ máy trống (≤ 10 lệnh)

Cần: Docker Desktop/Engine có `docker compose` v2, `git`, `bash` (Git Bash trên Windows), Python 3.11+, `curl`, `openssl`.
Không có `make`? Thay `make up` bằng `bash scripts/up.sh`, `make test` bằng `python tests/run_acceptance.py`.

```bash
git clone <repo> day28 && cd day28
printf 'LLM_API_KEY=<khóa của bạn>\nLLM_MODEL=gpt-4o-mini\n' > .llm.env && chmod 600 .llm.env   # mọi model LiteLLM hỗ trợ tool calling
make models          # tải mô hình embedding 384 chiều vào ./models (một lần)
make up              # STAGE=lite (mặc định, máy ~8 GB) | make up STAGE=full (máy >= 16 GB, cả 22 container)
make test            # 10 case chấp nhận; thoát != 0 nếu có case rớt
make stop            # dừng (giữ volume) ; make down = xóa volume để dựng lại từ đầu
```

`make up` tự sinh `.env` (bí mật ngẫu nhiên, quyền 600, gitignored), kéo image (thử lại khi mạng chập chờn), build image tự viết,
khởi động theo thứ tự phụ thuộc, chờ healthy, nạp dữ liệu seed, đăng ký Debezium, tạo virtual key LiteLLM có ngân sách,
chờ Gold công bố và tài liệu vào Qdrant. Gọi lại `make up` trên hệ đang chạy không làm hỏng gì.
Đổi nhà cung cấp/model: sửa `LLM_MODEL` trong `.llm.env` (ví dụ `openrouter/anthropic/claude-haiku-4.5`, `anthropic/claude-haiku-4-5`).

**STAGE=lite** (máy RAM thấp): bootstrap dữ liệu + CDC + lakehouse (Kafka, Debezium, Airflow, pipeline), chờ Gold & Qdrant sẵn
sàng, rồi tắt Kafka/Connect/Airflow và bật agent + quan sát. **STAGE=full**: tất cả cùng lúc. Từng chặng: `make up STAGE=cp3`,
`make verify STAGE=cp3` (cp1…cp7, ghi vào `evidence/`).

## Service và cổng (bind 127.0.0.1)

| Service | Cổng host | Vai trò |
|---|---|---|
| agent-api | 28101 | FastAPI + LangChain `create_agent`, checkpoint Postgres, HITL, `/chat`, `/tools/call` |
| airflow | 28102 | DAG `day28_data` (mỗi phút), `day28_docs` (10 phút) — scheduler + webserver chung 1 container |
| minio | 28103 / 28104 | S3 (bucket `lake`, `artifacts`, `langfuse`) / console |
| grafana | 28105 | dashboard 16 panel (xem ẩn danh chỉ đọc) |
| prometheus | 28106 | 10 target, rule SLO |
| qdrant | 28107 | collection `docs` 384 chiều, có API key |
| litellm | 28108 | gateway: alias `llm`, `embed`, `/mcp`, virtual key có ngân sách |
| langfuse-web | 28109 | trace `agent-chat`, `litellm-acompletion` |
| research-agent | 28111 | A2A (agent card công khai, POST cần token) |
| mcp-data / mcp-knowledge / mcp-actions | 28112 / 28113 / 28114 | MCP streamable HTTP `/mcp` |
| connect | 28115 | Debezium (connector `vin-cdc`) |
| pipeline | 28116 | bước Bronze→Silver→contract→Gold→publish, docs→Qdrant, API Gold |
| postgres, kafka, embedding (TEI), sandbox-runner, clickhouse, redis, langfuse-worker | không publish | nội bộ |

Mạng: `core-net`, `agents-net`, `obs-net`, `sandbox-net` (internal), `models` (internal, chỉ LiteLLM ↔ embedding).

## Khác biệt so với đặc tả (lý do: laptop 8 GB RAM)

- Embedding: **Text Embeddings Inference CPU** thay `vllm-embedding` (~0,5 GiB thay ~3,5 GiB), cùng mô hình
  `paraphrase-multilingual-MiniLM-L12-v2` 384 chiều, cùng alias `embed`, giao thức OpenAI `/v1/embeddings`.
- MinIO: fork cộng đồng `pgsty/minio` (MinIO đã ngừng phát hành image chính thức).
- Airflow scheduler + webserver chung 1 container; ClickHouse `mem_limit` 1,2 GiB; `STAGE=lite` mặc định.
- Sandbox: runc + cờ cứng hóa (Windows/Docker Desktop không có gVisor).

## Vai trò

Làm một mình — xem [TEAM.md](TEAM.md). Commit theo từng checkpoint (CP1 → CP7), mỗi CP có bằng chứng trong `evidence/`.
