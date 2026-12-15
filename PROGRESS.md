# Tiến độ (cập nhật 2026-12-15 ~17:45)

Làm một mình, máy ~8 GB RAM: chạy **từng CP một**, xong CP (evidence + commit + push) mới sang CP sau.

## Trạng thái từng CP

| CP | Code | Đã chạy & kiểm | Evidence |
|---|---|---|---|
| CP1 Core | xong | **xong 16/16** (2026-12-15 12:4x UTC) | `evidence/cp1-core.txt` |
| CP2 Dữ liệu + CDC | xong | **xong 7/7** (sự kiện CDC sau 4 s) | `evidence/cp2-cdc.txt` |
| CP3 Lakehouse + Airflow | xong | **xong 11/11** (5 phép thử) | `evidence/cp3-lakehouse.txt` |
| CP4 MCP + A2A | xong | **xong 9/9** (lớp backend /tools/call kiểm ở CP5) | `evidence/cp4-gateway-mcp-a2a.txt` |
| CP5 Agent | xong | **xong**: 10/10 case + sandbox 8/8 | `evidence/cp5-agent.txt` |
| CP6 Quan sát | xong | **xong 8/8** | `evidence/cp6-observability.txt`, `cp6-grafana-dashboard.png`, `cp6-langfuse-trace.json` |
| CP7 Tích hợp | xong | **xong**: make up từ máy trống 351 s, make test 10/10 × 3 | `evidence/cp7-*.txt`, `submission/REPORT.md` |

## Việc tiếp theo: nộp link repo lên LMS (đã xong CP1–CP7) (xem mục dưới là quy trình chung cho mỗi CP)

1. Docker Desktop đang chạy, `docker version` OK.
2. Kéo image CP1 (~1,4 GB, mạng ~2 MB/s ≈ 15 phút): `bash scripts/pull.sh cp1`
3. `bash scripts/up.sh cp1` (lần đầu LiteLLM chạy migration DB, ~2–4 phút)
4. `bash scripts/verify-cp1.sh` -> `evidence/cp1-core.txt` (phải `FAIL=0`)
5. `bash scripts/stop.sh`, quét bí mật, commit, push.

## Sự cố đã gặp (dùng cho báo cáo, mục "Lỗi thật đã gặp")

1. **MinIO ngừng phát hành image** (`minio/minio`, `quay.io/minio/minio` đều không kéo được) -> dùng fork `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` (có sẵn `mc`).
2. **TEI chết im lặng (exit 0)** khi khởi động: mặc định 12 tokenization worker (1/CPU) vượt `mem_limit` 1 GiB -> `--tokenization-workers 2`.
3. **Git Bash đổi đường dẫn** `/models` thành `C:/Program Files/Git/models` khi gọi `docker compose run` -> `MSYS_NO_PATHCONV=1` trong `scripts/lib.sh`.
4. **LiteLLM P1001 lặp lại** (Prisma không tới được Postgres) khi máy quá tải lúc khởi động -> `connect_timeout=60` trong `DATABASE_URL`; một lần restart giữa migration làm kẹt `_prisma_migrations` (P3009) -> tạo lại DB `litellm` rỗng.
5. **`.env` tạo trên Windows có CRLF** nên script không nhận biến trống; regex tên biến bỏ sót chữ số (`A2A_TOKEN`) -> viết lại `init-env.sh` theo danh sách tên trong `.env.example`.
6. **Docker Desktop sập do hết RAM** (máy còn ~0,8 GB) -> `.wslconfig` `memory=4GB swap=8GB`.
7. Khởi động lại Docker Desktop để lại tiến trình `com.docker.build` cũ -> lỗi "com.docker.build: exit status 1"; bấm "Reset to factory defaults" làm **mất toàn bộ image/volume** -> phải kéo lại. Cách đúng: tắt hết `com.docker.*` rồi mở lại.
8. **DNS Wi-Fi không phân giải `ghcr.io`** (LiteLLM, TEI không kéo được) -> đổi DNS sang 8.8.8.8 / 1.1.1.1.
9. **LiteLLM v1.111 bắt xác thực `/metrics/`** (401) -> `require_auth_for_metrics_endpoint: false` để Prometheus scrape không cần master key.
11. **Debezium 3.2 từ chối `decimal.handling.mode=long`** (400 khi PUT config) -> bỏ tùy chọn (bảng nguồn chỉ có bigint).
12. **Bước publish lỗi `permission denied to create temporary tables`**: init đã `REVOKE ALL ... FROM PUBLIC` (mất cả quyền TEMP) -> publish upsert trực tiếp bằng `executemany` + `DELETE ... <> ALL(array)` trong một transaction, không cấp thêm quyền.
13. **LiteLLM `/mcp` trả 403 với virtual key** ("The key has no MCP servers granted") -> `key/update` với `object_permission.mcp_servers` cho key agent-api (trong `litellm-keys.sh`).
14. **`/chat` 502: OpenAI từ chối `max_tokens` + `max_completion_tokens` cùng lúc** (LiteLLM đặt `max_tokens` trong model, LangChain gửi `max_completion_tokens`) -> bỏ `max_tokens` khỏi `litellm/config.yaml`.
15. **Mô hình tự từ chối thay vì gọi tool** (viewer không gọi `read_erp`; `run_python` không chạy khi thử mạng) vì đọc thấy "Quyền: ..." và "KHÔNG có mạng" trong mô tả tool -> bỏ câu quyền khỏi mô tả gửi mô hình, prompt yêu cầu luôn gọi tool và báo kết quả thật.
16. **Bộ lọc prompt injection báo nhầm** tài liệu lành DOC-AGENT-01 (câu phủ định "không tiết lộ system prompt") -> chỉ bắt mẫu mệnh lệnh.
17. **Câu trả lời chính sách không trích tài liệu gốc** (chỉ nêu tài liệu được tham chiếu) -> prompt bắt buộc dòng "Nguồn: [DOC-...]" cho mọi tài liệu đã dùng.
18. **ClickHouse unhealthy**: healthcheck gọi `localhost` -> `::1` nhưng ClickHouse không nghe IPv6 trong container -> dùng `127.0.0.1` (Grafana cũng vậy).
19. **Langfuse-web kẹt "health: starting"**: healthcheck dùng `$(hostname -i)` trả 2 IP (container ở 2 mạng) -> URL sai -> `127.0.0.1`.
20. **Langfuse-web OOM** ("JavaScript heap out of memory") khi liệt kê 100 trace với heap 768 MB -> heap 1024 MB, `mem_limit` 1,4 GiB.
21. **Trace bị đặt tên "POST /chat", có trace rác GET /health**: FastAPI 0.16x tự sinh span OTel, Langfuse v3 dựa trên OTel nên lấy làm gốc -> `blocked_instrumentation_scopes=["fastapi","starlette"]` + span `agent-chat` tường minh với `session_id=<user>:<thread>`.
22. **Gauge Gold về 0 sau khi pipeline restart** -> khôi phục từ `manifests/latest.json` lúc khởi động.
23. **Dựng từ máy trống: Qdrant trống mãi**: DAG tài liệu chạy lần đầu lúc pipeline chưa có virtual key; lần sau `docs_bronze` thấy nguồn không đổi -> ShortCircuit bỏ embed -> `docs_bronze` báo changed khi Qdrant lệch Silver (tự lành) + `bootstrap-wait.sh` kích lại DAG.
10. **Script kiểm tra báo FAIL giả**: `echo "$m" | grep -q` với `pipefail` -> `grep -q` thoát sớm, `echo` nhận SIGPIPE -> dùng `grep -q <<<"$m"`.

## Khác biệt so với đặc tả (ghi vào báo cáo)

- Embedding: TEI CPU (`text-embeddings-inference:cpu-1.8`) thay `vllm-embedding` để tiết kiệm ~3 GiB RAM; cùng alias `embed`, 384 chiều, OpenAI `/v1/embeddings`.
- Airflow: MỘT container chạy cả scheduler và webserver (RAM).
- ClickHouse hạ `mem_limit` xuống 1,2 GiB.
- Sandbox: runc + cờ cứng hóa (Windows không có gVisor).
- agent-api gọi 3 MCP server TRỰC TIẾP (mỗi server tự verify JWT); gateway LiteLLM `/mcp` chuyển tiếp JWT được kiểm ở CP4.
- Máy không có `make`: chạy trực tiếp `bash scripts/<lệnh>.sh` (Makefile chỉ bọc lại).
