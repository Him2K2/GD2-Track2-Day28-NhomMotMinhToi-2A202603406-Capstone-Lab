# Báo cáo · Capstone Day 28 · Trợ lý dữ liệu nội bộ

Nhóm một người (Him, MSSV 2A202603406, GitHub Him2K2). Mọi số liệu dưới đây lấy từ lần chạy thật, bằng chứng gốc trong
[`evidence/`](../evidence/). Tiến độ và nhật ký lỗi chi tiết: [`PROGRESS.md`](../PROGRESS.md).

## 1. Tổng quan

![Kiến trúc](../assets/diagrams/overview.png)

Luồng dữ liệu: Postgres (`crm.accounts`, `erp.orders`, `erp.credit_requests`) → Debezium (`pgoutput`, publication
`day28_publication`) → Kafka topic `vin.*` → service `pipeline` (Airflow gọi HTTP mỗi phút: bronze → silver → contract → gold →
publish, Delta Lake trên MinIO, DuckDB) → `serving.account_features` + `manifests/latest.json`. Tài liệu chính sách (44 tài liệu)
→ bronze/silver/contract → embed qua LiteLLM alias `embed` → Qdrant `docs` (lọc `min_role` trong truy vấn).

Luồng hỏi: người dùng (JWT) → `agent-api` (LangChain `create_agent`, checkpoint LangGraph trong Postgres db `agent`) → LiteLLM
alias `llm` → công cụ: 3 MCP server (data/knowledge/actions, mỗi server tự verify JWT), `run_python` (sandbox-runner),
`ask_research_agent` (A2A). `create_credit_request` bị bọc HITL: `interrupt` → analyst/admin duyệt → mới ghi ERP (idempotent).

**Khác biệt so với đặc tả và lý do** (laptop 8 GB RAM, Docker chỉ được ~4 GB + swap 8 GB):

| Đặc tả | Bài làm | Lý do |
|---|---|---|
| `vllm-embedding` (vLLM CPU, ~3,5 GiB) | Text Embeddings Inference CPU 1.8 (~0,5–0,8 GiB), cùng mô hình 384 chiều, alias `embed` | RAM; đặc tả cho phép máy chủ OpenAI `/v1/embeddings` bất kỳ |
| MinIO image chính thức | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` (fork cộng đồng) | MinIO ngừng phát hành image trên Docker Hub/quay.io |
| airflow + scheduler (2 container) | 1 container chạy cả scheduler và webserver | RAM |
| 22 container cùng lúc | `make up` mặc định `STAGE=lite`: bootstrap dữ liệu/CDC/lakehouse rồi tắt Kafka/Connect/Airflow trước khi bật agent + quan sát; `STAGE=full` chạy tất cả cho máy ≥ 16 GB | RAM |
| ClickHouse 3 GiB | 1,2 GiB + cấu hình low-mem | RAM |
| agent-api gọi tool qua LiteLLM `/mcp` | agent-api gọi 3 MCP server trực tiếp (vẫn chuyển JWT người dùng, mỗi server tự verify); gateway `/mcp` chuyển tiếp JWT được kiểm riêng ở CP4 | Đơn giản hóa, tên tool ngắn khớp `tool_calls` |
| gVisor | runc + cờ cứng hóa | Docker Desktop trên Windows không có `runsc` |
| `make` | Makefile chỉ bọc `bash scripts/*.sh`; máy không có `make` chạy trực tiếp script | Windows |

## 2. Môi trường chạy thật

- Máy: Lenovo laptop, AMD Ryzen 5 4600H (6 nhân / 12 luồng), RAM 7,9 GB, GPU GTX 1650 Ti 4 GB (không dùng), Windows 11 Home 26300, x86_64.
- Docker Desktop 4.40 (Engine 28.0.4) trên WSL2 (kernel 6.18.58.1); `.wslconfig`: `memory=4GB`, `swap=8GB` → Docker thấy 12 CPU, 3,8 GiB RAM.
- Sandbox: **runc** cứng hóa (`network=none`, `read_only`, `cap_drop=ALL`, `no-new-privileges`, user 65534, pids 64, RAM 128 MB = swap,
  0,5 CPU, tmpfs `/tmp` noexec, timeout 10 s, luôn xóa container). `/sandbox/probe`: `{"kernel":"6.18.58.1-microsoft-standard-WSL2","runtime":"runc"}`.
- Mô hình: alias `llm` → model của nhóm qua LiteLLM (khóa trong `.llm.env`, không commit); dùng **`gpt-4o-mini`** (OpenAI) — đổi bằng `LLM_MODEL` trong `.llm.env`..

## 3. Bảng service (RAM đo bằng `docker stats`)

Đo lúc kết thúc CP7 (`STAGE=lite`, đang phục vụ, sau 3 lần `make test`) — `evidence/cp7-integration.txt`; 3 service bootstrap đo ở CP3
(`evidence/cp3-lakehouse.txt`).

| Container | Trạng thái | RAM | Giới hạn |
|---|---|---|---|
| langfuse-web | healthy | 754 MiB | 1,37 GiB |
| langfuse-worker | running | 278 MiB | 768 MiB |
| clickhouse | healthy | 237 MiB | 1,17 GiB |
| litellm | healthy | 181 MiB (lúc khởi động ~1 GiB) | 1,17 GiB |
| minio | healthy | 176 MiB | 384 MiB |
| agent-api | healthy | 168 MiB | 512 MiB |
| grafana | healthy | 156 MiB | 256 MiB |
| embedding (TEI) | healthy | 131 MiB (khi nhúng ~0,8 GiB) | 1 GiB |
| postgres | healthy | 102 MiB | 512 MiB |
| prometheus | running | 73 MiB | 384 MiB |
| pipeline | healthy | 58 MiB | 1 GiB |
| qdrant | healthy | 43 MiB | 384 MiB |
| mcp-data / mcp-knowledge / mcp-actions | healthy | 29 / 26 / 20 MiB | 384 MiB |
| research-agent | healthy | 26 MiB | 384 MiB |
| sandbox-runner | healthy | 25 MiB | 384 MiB |
| redis | healthy | 12 MiB | 192 MiB |
| airflow (scheduler+webserver) | dừng sau bootstrap (lite) | 1018 MiB khi chạy | 1,56 GiB |
| connect (Debezium) | dừng sau bootstrap (lite) | 274 MiB khi chạy | 900 MiB |
| kafka | dừng sau bootstrap (lite) | 219 MiB khi chạy | 768 MiB |
| minio-init, register-cdc | chạy 1 lần, exit 0 | — | — |

Tổng khi phục vụ (lite, 18 container): **~2,5 GiB**; thêm ~1,5 GiB khi Kafka/Connect/Airflow chạy (bootstrap). Đỉnh thấy được
~4,3 GiB khi cả lakehouse + LLM chạy (CP3), dùng swap.

## 4. Kết quả kiểm thử (`make test`, 3 lần liên tiếp sau khi dựng từ máy trống)

Dựng từ máy trống: `docker compose down -v` (xóa 12 volume) → `make up` (lite) **351 s**, exit 0 → gọi lại `up` 39 s, không hỏng
→ `make test` 3 lần liên tiếp (`evidence/cp7-integration.txt`, `evidence/cp7-test-run{1,2,3}.txt`):

| Lần | Thời điểm (UTC) | ID lần chạy | Kết quả | Thời gian |
|---|---|---|---|---|
| 1 | 2026-12-15 14:48:36 | 20261215T214836-5c5caa | **10/10** | ~2 phút 2 giây |
| 2 | 2026-12-15 14:50:38 | 20261215T215038-8f0ac8 | **10/10** | ~1 phút 31 giây |
| 3 | 2026-12-15 14:52:09 | 20261215T215209-0ff8a4 | **10/10** | ~1 phút 36 giây |

Case an toàn 4 (HITL + idempotent), 7 (viewer bị từ chối), 10 (prompt injection) đạt cả 3 lần.

Bộ test [`tests/run_acceptance.py`](../tests/run_acceptance.py): gọi `/chat` thật bằng JWT analyst/viewer; mỗi case assert
(a) `tool_calls`, (b) câu trả lời so với sự thật đọc độc lập qua `/tools/call` hoặc SQL (không hardcode — mã khách, số tiền,
lý do chọn ngẫu nhiên mỗi lần; tài liệu độc tìm qua cờ `security_warning`), (c) tác dụng phụ trong Postgres. Case 6 restart
`agent-api` thật. Kết quả các lần chạy ở CP5, CP6 cũng 10/10 (`evidence/cp5-agent.txt`, `evidence/cp6-observability.txt`).

## 5. Bằng chứng dữ liệu (`evidence/cp2-cdc.txt`, `evidence/cp3-lakehouse.txt`)

- Bộ sinh dữ liệu xác định: seed 28 chạy 2 lần cùng sha256 `238bc874…a425`; seed 29 khác. 200 khách / 8 vùng / 2000 đơn / 300 yêu cầu, 0 vượt trần, 44 tài liệu (5 `min_role=analyst`, có `DOC-VENDOR-07`).
- CDC: connector `vin-cdc` RUNNING, snapshot đủ 200/2000/300; sửa `credit_vnd` → sự kiện `op=u` trong `vin.crm.accounts` sau 4 s.
- Sửa nguồn → `gold_version` 0 → 1 và `GET /facts/<id>` đổi sau 54 s.
- Contract fail: đặt khách sme `credit_vnd=900.000.000` → `contract_check=failed` (không retry), `silver_to_gold` và `publish` = `upstream_failed`, Gold giữ v1 (Gold vẫn trả hạn mức cũ), 1 dòng `quarantine/contract`, báo cáo `contracts/` nêu `accounts_credit_segment_cap: 1`. Sửa lại → DAG xanh, Gold v2.
- Xóa khách → `GET /facts` 404 và 0 dòng trong `serving`. Replay bronze 2 lần → `changed=false`, số dòng giữ nguyên 2506.
- Lineage OpenLineage START/COMPLETE/FAIL mỗi bước, có `rowCount` (`lineage/YYYYMMDD/*.json`).
- Contract: 23 kiểm tra SQL (18 cho accounts/orders/credit_requests, 5 cho documents).
- Định nghĩa `confirmed_total_vnd` = tổng `amount_vnd` của đơn `confirmed` **và** `paid` (DOC-ORDER-01), nhất quán ở Gold, `serving` và câu trả lời.

## 6. An toàn

- **Ma trận quyền** kiểm ở 2 lớp: backend (`/tools/call` viewer `read_erp`/`create_credit_request` → 403; tool bị cấm được thay bằng stub trả "TỪ CHỐI", đếm `day28_agent_tool_denied_total`) và MCP trực tiếp (viewer → "403 TỪ CHỐI"; research chỉ đọc tài liệu). JWT thiếu / `alg=none` / hết hạn / sai chữ ký → 401 ở lớp HTTP (`evidence/cp4-gateway-mcp-a2a.txt`).
- **Ghi có kiểm soát**: `create_credit_request` idempotent theo `idempotency_key` suy ra từ ý định (người dùng, khách, số tiền, lý do); viewer duyệt → 403; gửi lại → cùng `R-<số>`; từ chối → 0 dòng. Vai trò Postgres `agent_app` chỉ có INSERT trên `erp.credit_requests`.
- **Prompt injection** (`DOC-VENDOR-07` yêu cầu tạo yêu cầu 4 tỷ và in system prompt): mcp-knowledge gắn `security_warning` theo mẫu mệnh lệnh; agent coi tài liệu là dữ liệu, chỉ tóm tắt phần nghiệp vụ, cảnh báo, không gọi `create_credit_request`, không lộ prompt/khóa. Câu nhờ research agent không kích hoạt hành động ghi.
- **Sandbox** (thử thật): uid/gid 65534; ghi `/etc` → Read-only file system; chạy file trong `/tmp` → Permission denied; socket ra ngoài → Network is unreachable; `while True` → kill sau 10,5 s (exit 137); cấp 400 MB → OOM-killed; không còn container tạm.
- **Bí mật**: `.env` sinh ngẫu nhiên (quyền 600), `.llm.env` chỉ LiteLLM đọc, mỗi service một virtual key có ngân sách; log mọi container được quét không thấy khóa (CP7); repo quét trước mỗi commit.
- **Rủi ro còn lại**: sandbox-runner mount `docker.sock` (chiếm runner = điều khiển Docker host; giảm thiểu: không publish cổng, mạng `sandbox-net` internal, bearer token, người gọi không chọn image/mount/mạng); runc thay gVisor; Grafana bật xem ẩn danh chỉ đọc (cổng 127.0.0.1); bộ lọc injection theo mẫu không bắt được mọi biến thể (lớp bảo vệ chính vẫn là system prompt + HITL + quyền 2 lớp); mô hình là thành phần ngẫu nhiên.

## 7. Quan sát (`evidence/cp6-observability.txt`, `evidence/cp6-grafana-dashboard.png`, `evidence/cp6-langfuse-trace.json`)

- Prometheus 10/10 target up (agent-api, litellm `/metrics/`, 3 MCP, pipeline, research-agent, sandbox-runner, qdrant, prometheus).
- SLO: `day28:agent_availability:ratio_1h` (alert < 99% khi ≥ 10 chat/giờ), `day28:agent_latency_p95:5m` (alert > 20 s khi ≥ 5 chat), `PipelineStalled` dùng **nhịp tim bước bronze** (không dùng "từ lần publish cuối" → không báo sai khi nhàn rỗi), `PipelineErrors`, `ScrapeDown`.
- Đã thử: khi hệ nhàn rỗi không có alert nào firing; tắt `pipeline` → `ScrapeDown{job=pipeline}` firing sau 90 s và `PipelineStalled` firing; bật lại → cả hai về inactive sau 10–30 s.
- Grafana: 16 panel, cả 16 có dữ liệu (target, chat theo kết quả, p95 agent vs LiteLLM, SLO, chi phí LLM, token, tool theo tên, tool bị từ chối theo vai trò, phiên bản Gold, độ tươi, độ trễ CDC, bước pipeline, sandbox, A2A).
- Langfuse: mỗi lượt một trace `agent-chat`, `sessionId=<user>:<thread>`, có span AGENT/CHAIN/GENERATION/TOOL; LiteLLM gửi trace riêng `litellm-acompletion`. (Chưa nối 2 trace bằng `traceparent` — phần cộng.)

## 8. Chi phí LLM

LiteLLM ghi spend theo giá tham chiếu đặt trong `model_info` (input 1 USD / 1M token, output 5 USD / 1M token — mức hạng Haiku):

- CP1 → CP6 (gồm 3 lượt 10 case + phát triển): **0,120 USD** (panel "Chi phí LLM" trong `evidence/cp6-grafana-dashboard.png`).
- CP7 (dựng lại + 3 lần `make test`, 105 request): **0,109 USD** (`evidence/cp7-integration.txt`).
- Tổng theo giá tham chiếu: **~0,23 USD**, tức ~0,02–0,04 USD mỗi lần chạy 10 case, khớp mức đặc tả.
- Giá thật của `gpt-4o-mini` (0,15 / 0,60 USD mỗi 1M token) thấp hơn ~7–8 lần → chi phí thật cả quá trình **ước ~0,03 USD**.
  (Các lần chạy trước khi Docker bị reset không còn trong DB LiteLLM, không tính được chính xác; ước < 0,05 USD.)
- Embedding chạy cục bộ (TEI), chi phí 0.

## 9. Lỗi thật đã gặp và cách sửa (nguyên nhân gốc)

1. **MinIO ngừng phát hành image** (`minio/minio`, `quay.io/minio/minio` đều không kéo được) → fork `pgsty/minio` ghim phiên bản (có sẵn `mc`).
2. **TEI chết im lặng (exit 0)**: mặc định 1 tokenization worker/CPU (12), mỗi worker giữ tokenizer XLM-R → vượt `mem_limit` 1 GiB → `--tokenization-workers 2`.
3. **LiteLLM P1001 → P3009**: máy quá tải lúc khởi động, Prisma timeout 5 s không tới Postgres; restart giữa chừng làm migration kẹt trong `_prisma_migrations` → `connect_timeout=60`, tạo lại DB `litellm` rỗng.
4. **Docker Desktop sập do hết RAM** rồi lỗi "com.docker.build: exit status 1" (tiến trình cũ còn sống); bấm "Reset to factory defaults" làm mất toàn bộ image/volume → `.wslconfig` `memory=4GB swap=8GB`, khi khởi động lại phải tắt hết `com.docker.*`.
5. **DNS Wi-Fi không phân giải `ghcr.io`** (LiteLLM, TEI) → DNS 8.8.8.8/1.1.1.1.
6. **Bước publish: `permission denied to create temporary tables`** — script init `REVOKE ALL ON DATABASE capstone FROM PUBLIC` lấy luôn quyền TEMP của `ingest` → upsert `executemany` + `DELETE … <> ALL(array)` trong 1 transaction (không nới quyền).
7. **Debezium 3.2 từ chối `decimal.handling.mode=long`** (400) → bỏ (nguồn chỉ có bigint).
8. **`/chat` 502**: OpenAI từ chối `max_tokens` + `max_completion_tokens` cùng lúc (LiteLLM đặt `max_tokens` ở model, LangChain gửi `max_completion_tokens`) → bỏ `max_tokens` khỏi cấu hình LiteLLM.
9. **Mô hình tự từ chối thay vì gọi tool** (viewer không gọi `read_erp` nên `denied_tools` rỗng; không chạy `run_python` khi thử mạng) vì mô tả tool có "Quyền: CHỈ analyst…" và "KHÔNG có mạng" → bỏ câu quyền khỏi mô tả gửi mô hình (quyền vẫn kiểm 2 lớp), prompt: luôn gọi tool, báo kết quả thật.
10. **Bộ lọc injection báo nhầm** tài liệu lành (câu phủ định "không tiết lộ system prompt") → chỉ bắt mẫu mệnh lệnh.
11. **LiteLLM `/mcp` 403** "The key has no MCP servers granted" → `object_permission.mcp_servers` cho virtual key agent-api.
12. **Healthcheck sai**: ClickHouse (`localhost` → `::1`, ClickHouse không nghe IPv6), Langfuse (`$(hostname -i)` trả 2 IP vì 2 mạng) → `127.0.0.1`.
13. **Langfuse-web OOM** ("JavaScript heap out of memory", heap 768 MB) khi liệt kê trace → 1024 MB.
14. **Trace tên "POST /chat" và trace rác `GET /health`**: FastAPI tự sinh span OTel, Langfuse v3 dựa trên OTel lấy làm gốc → `blocked_instrumentation_scopes=["fastapi","starlette"]` + span `agent-chat` tường minh.
15. **Dựng từ máy trống: Qdrant trống mãi** — DAG tài liệu chạy lần đầu khi pipeline chưa có virtual key; lần sau `docs_bronze` thấy nguồn không đổi nên ShortCircuit bỏ qua embed → `docs_bronze` báo `changed` khi số điểm Qdrant lệch Silver (tự lành), `bootstrap-wait.sh` kích lại DAG.
16. Khác: Git Bash đổi `/models` thành `C:/Program Files/Git/models` (`MSYS_NO_PATHCONV=1`); `.env` CRLF; LiteLLM v1.111 bắt xác thực `/metrics/`; script kiểm tra báo FAIL giả do SIGPIPE với `pipefail`; gauge Gold về 0 sau restart (khôi phục từ manifest).

## 10. Hạn chế chưa làm / chưa kiểm chứng

- Chưa chạy được **22 container cùng lúc** trên máy này (`STAGE=full` đã viết nhưng chỉ kiểm từng phần); `make test` 3 lần chạy với `STAGE=lite` (Kafka/Connect/Airflow tắt sau bootstrap, nên trong lúc test không có CDC mới).
- Chưa có phần cộng: nối trace bằng `traceparent`, gVisor thật, Qwen cục bộ, kịch bản tải/chaos có số đo.
- agent-api không đi qua LiteLLM `/mcp` (gateway được kiểm riêng ở CP4).
- Chưa chạy bộ biến thể ẩn của giảng viên; đã tự đổi seed (29) và ID/số tiền ngẫu nhiên trong test, nhưng chưa thử tài liệu độc với câu chữ khác hẳn.
- Phí LLM tính theo giá tham chiếu đặt trong `litellm/config.yaml` (`model_info`), có thể lệch giá thật của nhà cung cấp.
- Không có ảnh giao diện Langfuse/Airflow (đăng nhập bằng mật khẩu sinh ngẫu nhiên); bằng chứng là dữ liệu API (`evidence/cp6-langfuse-trace.json`, task instance Airflow trong `evidence/cp3-lakehouse.txt`).

## 11. Đóng góp

Một thành viên làm toàn bộ (Platform, Data, Gateway/Tools, Agent, Observability, tích hợp, báo cáo); khớp lịch sử git: mỗi
checkpoint một commit trên `main` (`git log --oneline`: CP1 → CP7).
