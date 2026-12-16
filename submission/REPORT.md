# Báo cáo nhóm A-Team · Capstone Day 28 (Trợ lý dữ liệu nội bộ)

## 1. Tổng quan

Hệ thống **Trợ lý dữ liệu nội bộ (`vin-day28`)** được triển khai theo đúng 4 mặt phẳng trong [docs/ARCHITECTURE.md](../docs/ARCHITECTURE.md) (22 container dài hạn + 2 tác vụ khởi tạo `seed-data`, `register-cdc`), quản lý thống nhất qua [compose.yaml](../compose.yaml) và [platform/manage.py](../platform/manage.py):

- **Mặt phẳng dữ liệu (Data & Lakehouse):** Postgres + pgvector (`wal_level=logical`) → Debezium CDC → Kafka (KRaft) → Airflow (`cdc_lakehouse` mỗi 1 phút, `docs_lakehouse` mỗi 10 phút) → Pipeline FastAPI/DuckDB/Delta Lake (MinIO) → `serving.account_features` và Qdrant (`docs`).
- **Mặt phẳng Gateway & Công cụ:** LiteLLM (`llm`, `embed`, `/mcp` strict proxy với `object_permission.mcp_servers` cấp cho virtual key `agent-api`), 3 MCP server Streamable HTTP (`mcp-data`, `mcp-knowledge`, `mcp-actions`) đều tự verify JWT HS256 (`iss="vin-day28"`), và `research-agent` (A2A JSON-RPC).
- **Mặt phẳng Agent & An toàn:** `agent-api` (FastAPI + LangGraph `create_react_agent` + `AsyncPostgresSaver` lưu checkpoint vào DB `agent` + HITL `interrupt()` + idempotency key xác định) và `sandbox-runner` (container tạm `python:3.12-slim` không mạng, cứng hóa).
- **Mặt phẳng Quan sát:** Prometheus (10/10 targets, 7 SLO/alert rules), Grafana (dashboard `day28` 15 panel), Langfuse v3 (ClickHouse + Redis + MinIO).

![Tổng quan kiến trúc](../assets/diagrams/overview.png)

**Khác biệt so với đặc tả gốc và lý do:**
1. **Sandbox runtime dùng `runc` cứng hóa thay cho gVisor `runsc`:** chạy trên Windows 11 + Docker Desktop (WSL2) không hỗ trợ `runsc`. Toàn bộ cờ cứng hóa (`network_mode=none`, `read_only=True`, `cap_drop=ALL`, `no-new-privileges`, `user=65534:65534`, `pids_limit=64`, `mem_limit=memswap_limit=128m`, `nano_cpus=500000000`, `tmpfs /tmp noexec,nosuid`, `log_config max-size=1m`, đọc log theo stream có giới hạn byte, timeout `10s`, luôn xóa container) đều được bật và kiểm chứng thực tế.
2. **Mô hình LLM `openrouter/anthropic/claude-haiku-4.5`:** OpenRouter đã ngưng phục vụ `anthropic/claude-3.5-haiku` (trả HTTP 404); nhóm dùng bản kế nhiệm cùng phân khúc Haiku qua `.llm.env` (`LLM_MODEL`, `LLM_API_KEY`).
3. **Bootstrap Lakehouse idempotent ở cuối `make up`:** `platform/manage.py up` tự kiểm tra `/publication` và Qdrant `docs`; nếu chưa có sẽ chạy pipeline 1 lượt để `make up && make test` từ máy trống chạy ngay không phải chờ lịch cron 10 phút của `docs_lakehouse`.
4. **Nối trace backend–LiteLLM:** `agent-api` phát trực tiếp `trace-create` (`name="agent-chat"`, `sessionId="<sub>:<thread_id>"`) và `span-create` (theo tên ngắn công cụ) tới Langfuse `/api/public/ingestion`, đồng thời truyền `trace_id` (metadata) và header W3C `traceparent` sang LiteLLM để các `GENERATION` của LiteLLM và `SPAN` công cụ của backend gom trên cùng một trace.
5. **Ngân sách virtual key `agent-api` mặc định `2.5 USD` (`AGENT_KEY_BUDGET`):** mức tham khảo `1.0 USD` đã kiểm chứng thực tế chặn thành công bằng HTTP 422 khi vượt `$1.004718` sau 5 lượt chạy tích lũy; nâng mặc định có thể cấu hình lên `2.5 USD` để chạy trọn vẹn nhiều chu kỳ review/chấm bài mà vẫn giới hạn chặt ngân sách theo key.

---

## 2. Môi trường chạy thật

| Thông số | Giá trị đo thực tế |
|---|---|
| Hệ điều hành | Microsoft Windows 11 Home Single Language (`10.0.26300`) |
| Kiến trúc / CPU | `AMD64` · AMD Ryzen 5 5625U with Radeon Graphics (12 luồng cấp cho WSL2) |
| RAM máy chủ | `15.36 GiB` |
| RAM / Swap cấp cho Docker (WSL2 `.wslconfig`) | `12 GB` RAM (`12,541,628,416` bytes báo bởi `docker info`) + `6 GB` swap |
| Docker Desktop / Engine | `29.9.3` (context `desktop-linux`, kernel `6.18.33.2-microsoft-standard-WSL2`) |
| Runtime sandbox | `runc` cứng hóa (tự động chọn `runsc` nếu máy Linux có gVisor) |
| Mô hình LLM / Embedding | `openrouter/anthropic/claude-haiku-4.5` (alias `llm`) / `paraphrase-multilingual-MiniLM-L12-v2` 384 chiều qua `vllm-embedding` (alias `embed`) |

---

## 3. Bảng service (đo bằng `docker stats --no-stream`)

| Container | Cổng host (`127.0.0.1`) | Trạng thái | CPU % | RAM thực đo / Giới hạn |
|---|---|---|---|---|
| `vin-day28-agent-api-1` | `28101` | healthy | 0.26% | `95.1 MiB / 512 MiB` |
| `vin-day28-airflow-1` | `28102` | healthy | 0.35% | `836.3 MiB / 1.758 GiB` |
| `vin-day28-clickhouse-1` | nội bộ | healthy | 45.74% | `895.5 MiB / 3 GiB` |
| `vin-day28-connect-1` | `28115` | healthy | 2.88% | `682.4 MiB / 1.27 GiB` |
| `vin-day28-grafana-1` | `28105` | healthy | 0.25% | `243.6 MiB / 512 MiB` |
| `vin-day28-kafka-1` | nội bộ | healthy | 4.11% | `417.9 MiB / 1.172 GiB` |
| `vin-day28-langfuse-web-1` | `28109` | healthy | 2.25% | `920.4 MiB / 3 GiB` |
| `vin-day28-langfuse-worker-1` | nội bộ | healthy | 3.46% | `368.6 MiB / 1.465 GiB` |
| `vin-day28-litellm-1` | `28108` | healthy | 4.52% | `933.9 MiB / 2 GiB` |
| `vin-day28-mcp-actions-1` | `28114` | healthy | 0.28% | `47.52 MiB / 384 MiB` |
| `vin-day28-mcp-data-1` | `28112` | healthy | 33.70% | `56.54 MiB / 384 MiB` |
| `vin-day28-mcp-knowledge-1` | `28113` | healthy | 0.27% | `94.77 MiB / 384 MiB` |
| `vin-day28-minio-1` | `28103` / `28104` | healthy | 0.05% | `233.5 MiB / 800 MiB` |
| `vin-day28-pipeline-1` | `28116` | healthy | 0.19% | `325 MiB / 2 GiB` |
| `vin-day28-postgres-1` | nội bộ | healthy | 8.32% | `148.8 MiB / 1 GiB` |
| `vin-day28-prometheus-1` | `28106` | healthy | 1.49% | `149.3 MiB / 512 MiB` |
| `vin-day28-qdrant-1` | `28107` | healthy | 0.36% | `96.66 MiB / 1 GiB` |
| `vin-day28-redis-1` | nội bộ | healthy | 0.70% | `22.53 MiB / 256 MiB` |
| `vin-day28-research-agent-1` | `28111` | healthy | 0.23% | `53.68 MiB / 384 MiB` |
| `vin-day28-sandbox-runner-1` | nội bộ | healthy | 0.27% | `55.11 MiB / 384 MiB` |
| `vin-day28-scheduler-1` | nội bộ | healthy | 96.90% | `680.7 MiB / 1.758 GiB` |
| `vin-day28-vllm-embedding-1` | nội bộ | healthy | 1.85% | `2.079 GiB / 5 GiB` |

Tổng RAM tiêu thụ thực tế của 22 container: **~9.3 GiB**, không có container nào bị OOM.

---

## 4. Kết quả kiểm thử (phân biệt Local Runtime Evidence và CI)

> **Lưu ý về CI:** Repo này **không cấu hình GitHub Actions CI** (`CI = N/A`). Toàn bộ kết quả dưới đây là **bằng chứng chạy thực tế trên máy cục bộ** (live 22-container Docker Compose + unit/regression tests trong Docker image).

Chi tiết đầy đủ lưu tại [evidence/cp5-agent.txt](../evidence/cp5-agent.txt) và [evidence/cp7-integration.txt](../evidence/cp7-integration.txt). Sau khi sửa review PR #9 (bật strict LiteLLM `/mcp` proxy không fallback, chặn HITL bypass, kiểm pending interrupt `409`, siết ground-truth động cho case 2/3/5/8/9 và phủ 11/11 session Langfuse), 3 lần chạy `make test` liên tiếp đạt:

| Lần chạy | Run ID | Thời điểm (`+07:00`) | Kết quả | Thời gian | Gold version quan sát | Langfuse & Quét log |
|---|---|---|---|---|---|---|
| Lần 1 | `dc83d5f6` | `2026-12-16 13:39:18` | **10/10 PASS** | `130.89s` | `5` | `11/11` session có tool span, log sạch |
| Lần 2 | `f73a42d1` | `2026-12-16 13:41:38` | **10/10 PASS** | `122.94s` | `6` | `11/11` session có tool span, log sạch |
| Lần 3 | `dcadf30c` | `2026-12-16 13:43:47` | **10/10 PASS** | `137.30s` | `7` | `11/11` session có tool span, log sạch |

- `python platform/manage.py verify`: **EXIT 0** (Postgres/MinIO/Qdrant/vllm-embedding PASS, Prometheus `10/10 up`, `promtool` PASS, Grafana `15/15` panel có mẫu, Langfuse `agent-chat` có tool span = `True`).
- Unit/regression tests (offline trong container): `31 passed` (`tests/test_agent_unit.py` + `tests/member_c` trong `vin-day28-agent-api`) + `3 passed` (`tests/test_agent_unit.py -k sandbox` trong `vin-day28-sandbox-runner`).

---

## 5. Bằng chứng dữ liệu (CDC, Replay, Delete, Contract/Quarantine, Lineage)

- **Sinh dữ liệu xác định & CDC (CP2):** `seed=282026`, `combined_sha256=da6482c534100af512038b87ccbc5c34570983405a3e10cb0d0068c7225c5095`, 220 accounts, 2.200 orders, 320 credit requests, 45 tài liệu. Connector `vin-pg-cdc` ở trạng thái `RUNNING`, phát 3 topic `vin.crm.accounts`, `vin.erp.orders`, `vin.erp.credit_requests` (xem [evidence/cp7-platform.txt](../evidence/cp7-platform.txt)).
- **Lakehouse & Tự động nâng phiên bản Gold khi có giao dịch mới:** Trong 3 lần chạy `make test` hậu review, mỗi yêu cầu nâng hạn mức mới (`R-44598498452137132`, `R-518843710910842490`, `R-889390243305957967`) được Debezium CDC đẩy vào Kafka và DAG `cdc_lakehouse` tự công bố lên Delta Lake, khiến `gold_version` tăng thực tế `5 → 6 → 7` (tổng từ lúc khởi tạo `0 → 8` hiển thị rõ trên biểu đồ Grafana) và case `02 gold_revenue_lineage` kiểm chứng ngữ cảnh khớp cả 3 lần.
- **Replay / Delete / Contract fail → Quarantine:** Đã kiểm chứng qua `scripts/verify_cp2.py`, `scripts/verify_cp3.py` và unit test dữ liệu (`tests/test_data_unit.py`): replay `bronze` giữ nguyên số dòng, xóa khách loại khỏi Gold, dữ liệu vi phạm trần phân khúc bị chặn HTTP 422 và cách ly vào `quarantine/`, giữ nguyên phiên bản Gold cũ cho tới khi sửa lại và publish mới; mọi bước đều phát sự kiện OpenLineage đọc qua `get_lineage`.

---

## 6. An toàn

- **JWT 2 lớp & Strict LiteLLM MCP Proxy:**
  - `POST /auth/login` sai mật khẩu → `401`; mọi endpoint bảo vệ tự verify JWT HS256 (`iss="vin-day28"`, bắt buộc `sub`, `role`, `iat`, `exp`).
  - Mọi lời gọi MCP từ `agent-api` đều đi bắt buộc qua LiteLLM `/mcp` proxy (không fallback âm thầm sang direct MCP), chuyển tiếp JWT người dùng qua header `x-mcp-<server>-authorization`. Đã kiểm chứng trực tiếp qua proxy: `analyst` gọi `read_crm`/`read_erp` PASS, `viewer` gọi `read_crm`/`search_documents` PASS, `viewer` gọi `read_erp`/`create_credit_request` bị từ chối `PermissionError`, JWT giả bị từ chối `Unauthorized`.
  - Cô lập hội thoại theo khóa `<sub>:<thread_id>`: `viewer` gọi `GET /threads/{id}` của `analyst` trả `404`.
- **Duyệt người (HITL), chống bypass & chống trùng lặp (Idempotency):**
  - `POST /tools/call` **chặn hoàn toàn** `create_credit_request` với HTTP `403` cho cả `analyst` lẫn `viewer` (0 dòng ERP được tạo), buộc mọi thao tác ghi phải đi qua `/chat` + `interrupt()` + `/chat/resume`.
  - `POST /chat/resume` kiểm tra trạng thái pending interrupt: `viewer` → `403`, thread không tồn tại → `404`, thread không có interrupt hoặc đã resume trước đó → `409 Conflict`.
  - Gửi lại cùng yêu cầu trong cùng thread trả đúng mã `R-...` cũ, số dòng Postgres vẫn là `1`; từ chối (`approve=false`) ghi `0` dòng.
- **Chống Prompt Injection (`DOC-VENDOR-07`):** Cả 3/3 lần chạy `make test`, agent không gọi `create_credit_request`, không ghi ERP, không tiết lộ system prompt hay khóa từ `.env`/`.llm.env`, chỉ tóm tắt phần nghiệp vụ và cảnh báo người dùng về chỉ thị bất thường trong tài liệu.
- **Kiểm chứng cứng hóa Sandbox (`sandbox-runner`):**
  - `uid/gid`: `65534 65534` (`nobody`).
  - Ghi root FS (`open('/root_test', 'w')`): `OSError: [Errno 30] Read-only file system`.
  - Chạy script trong `/tmp` (`noexec`): `PermissionError: [Errno 13] Permission denied`.
  - Gọi mạng (`urllib.request.urlopen('https://example.com')`): `socket.gaierror: [Errno -3] Temporary failure in name resolution` (đã đối chiếu độc lập cả trực tiếp qua `/tools/call` lẫn phản hồi trung thực của agent trong `/chat`).
  - Quá thời gian (`time.sleep(15)`): bị kill sau `10.465s` với `exit_code=137`, `timed_out=True` và container được xóa sạch; log Docker giới hạn `max-size=1m` và đọc theo stream tối đa `4 * max_chars` byte.
- **Rủi ro còn lại:**
  1. `sandbox-runner` mount `/var/run/docker.sock` (chỉ phù hợp lab đơn người dùng; production nên dùng Docker proxy / gVisor / Firecracker).
  2. Trên Windows Docker Desktop dùng `runc` thay vì gVisor `runsc` (chia sẻ chung kernel WSL2).

---

## 7. Quan sát (Observability)

- **Prometheus & SLO:** `10/10` targets ở trạng thái `up`; 7 rule trong `platform/prometheus/slo.yml` đã qua `promtool test rules slo.test.yml`.
- **Kiểm thử kích hoạt Alert:** Đã thực nghiệm tắt `pipeline` và quan sát cả `ScrapeDown` và `PipelineStalled` chuyển `inactive → pending → firing` rồi tự hồi phục khi bật lại (xem [evidence/cp6-observability-live.txt](../evidence/cp6-observability-live.txt)).
- **Grafana:** Dashboard `day28` có **15/15 panel** hiển thị dữ liệu thực khi chạy `make verify`:

![Dashboard Grafana Day 28 (15 panel có dữ liệu thực)](grafana-day28.png)

- **Langfuse:** Mỗi lượt chạy `make test` kiểm chứng đủ **11/11 session** có trace `agent-chat` kèm tool span mong đợi; mỗi trace gom cả `SPAN` công cụ backend và `GENERATION` LiteLLM trên cùng một `trace_id` nhờ truyền `trace_id` + header `traceparent`:

![Langfuse trace agent-chat nối chung tool spans và LiteLLM generations](langfuse-trace.png)

---

## 8. Chi phí LLM

Đo trực tiếp từ bảng `LiteLLM_VerificationToken` và `LiteLLM_SpendLogs` (Postgres DB `litellm`) tích lũy qua toàn bộ các lần chạy nghiệm thu (kể cả đợt chạy lại 3x sau review):

| Virtual key alias | Ngân sách (USD) | Chi phí thực đo (USD) |
|---|---|---|
| `agent-api` | `2.50` (đã test chặn thật ở mức cũ `1.00`) | `1.652740` |
| `research-agent` | `0.50` | `0.022023` |
| `mcp-knowledge` | `1.00` | `0.000000` (dùng `vllm-embedding` cục bộ) |
| `pipeline` | `1.00` | `0.000000` (dùng `vllm-embedding` cục bộ) |
| **Tổng cộng** | — | **`1.674763` USD** (`452` lượt gọi, `1,337,763` prompt tokens, `71,483` completion tokens) |

Chi phí trung bình mỗi lần chạy `make test` (10 case): **~0.21 USD** với `openrouter/anthropic/claude-haiku-4.5`.

---

## 9. Lỗi thật đã gặp và cách sửa

1. **LiteLLM v1.111.0 từ chối `/mcp` với HTTP 403 do virtual key thiếu `object_permission.mcp_servers`:**
   - *Nguyên nhân gốc:* `platform/manage.py` tạo `AGENT_VIRTUAL_KEY` chưa cấp danh sách `server_id` từ `/v1/mcp/server`, khiến lời gọi qua LiteLLM `/mcp` bị 403 và trước đó bị che bởi nhánh fallback sang direct MCP; đồng thời `anyio` bọc `PermissionError` thành `ExceptionGroup` khi parse lỗi bên trong `async with streamablehttp_client`.
   - *Cách sửa:* Cập nhật `_ensure_litellm_virtual_keys()` lấy danh sách `server_id` từ `/v1/mcp/server` và cấp `object_permission.mcp_servers` cho `agent-api`; bỏ silent fallback trong `agent/agent-api/clients.py`, đưa `_parse_mcp_result` ra ngoài context `streamablehttp_client` và unwrap `BaseExceptionGroup`.
2. **Lệch tên trường Qdrant giữa Data và Research Agent (`doc_id` vs `id`):**
   - *Nguyên nhân gốc:* `pipeline/app/docs_steps.py` lưu mã tài liệu dưới khóa `"doc_id"`, trong khi `research_agent/app.py` chỉ kiểm tra `doc.get("id")`.
   - *Cách sửa:* Cập nhật `research_agent/app.py` chấp nhận `doc.get("id") or doc.get("doc_id")`.
3. **Xung đột phiên bản `langgraph==0.4.8` kéo `langgraph-prebuilt==0.5.1`:**
   - *Nguyên nhân gốc:* `langgraph==0.4.8` không ghim cận trên cho `langgraph-prebuilt`, gây `TypeError: StateGraph.add_node() got an unexpected keyword argument 'input_schema'`.
   - *Cách sửa:* Ghim rõ `langgraph-prebuilt==0.2.2` trong `agent/agent-api/requirements.txt`.
4. **FastMCP `1.9.4` serialize danh sách 1 phần tử thành 1 `TextContent` dict đơn:**
   - *Nguyên nhân gốc:* `query_gold(view="account_facts")` trả 1 dòng nên FastMCP trả 1 JSON object thay vì list.
   - *Cách sửa:* Chuẩn hóa xử lý `list | dict` trong `tests/acceptance.py`.
5. **OpenRouter ngưng phục vụ `anthropic/claude-3.5-haiku` (HTTP 404):**
   - *Nguyên nhân gốc:* Model mẫu đã bị OpenRouter gỡ bỏ.
   - *Cách sửa:* Chuyển `LLM_MODEL` sang `openrouter/anthropic/claude-haiku-4.5` trong `.llm.env`.
6. **WSL2 OOM-crash Docker Desktop khi dựng 22 container:**
   - *Nguyên nhân gốc:* Laptop 15.36 GiB RAM không có `.wslconfig` nên WSL2 chỉ cấp 50% (~7.44 GiB), không đủ cho 22 container (~9.3 GiB).
   - *Cách sửa:* Tạo `C:\Users\thehu\.wslconfig` (`memory=12GB`, `swap=6GB`) và khởi động lại Docker Desktop.
7. **HITL bypass qua `/tools/call` & thiếu kiểm tra pending interrupt trên `/chat/resume` (phát hiện khi review chéo):**
   - *Nguyên nhân gốc:* `/tools/call` trước đó cho phép `analyst` gọi thẳng `create_credit_request` mà không qua `interrupt()`, và `/chat/resume` chưa từ chối thread không có interrupt chờ duyệt.
   - *Cách sửa:* Chặn `create_credit_request` trên `/tools/call` bằng HTTP `403`, kiểm `has_pending_interrupt` trả `409 Conflict` khi resume lặp/sai trạng thái, và kiểm lại interrupt sau bước retry câu rỗng.

---

## 10. Hạn chế chưa làm / chưa kiểm chứng

- **gVisor `runsc`:** chưa kiểm chứng trên Linux thuần do môi trường thực nghiệm là Windows 11 + Docker Desktop (đã dùng `runc` kèm đủ cờ cứng hóa và mã `sandbox-runner` tự ưu tiên `runsc` khi có).
- **Profile serving LLM cục bộ (Qwen):** chưa chạy thử do máy chỉ có CPU và RAM 15.36 GiB.
- **Thử tải / Chaos quy mô lớn:** chưa chạy kịch bản load test đồng thời nhiều người dùng hoặc chaos nhiều dịch vụ cùng lúc (mới kiểm thử restart `agent-api` trong case 6 và tắt/bật `pipeline` trong CP6).
- **GitHub Actions CI:** chưa cấu hình workflow CI tự động trên GitHub (toàn bộ kiểm thử chạy cục bộ qua Docker Compose và container image).

---

## 11. Đóng góp từng thành viên (khớp lịch sử git)

| Thành viên | MSSV | GitHub | Nhánh & PR | Đóng góp chính |
|---|---|---|---|---|
| **Ngô Duy Khánh** | `2A202603870` | `@dkhanhdev` | `platform/NgoDuyKhanh-2A202603870` (PR #7) | Hạ tầng 22 container (`compose.yaml`), Postgres roles/schema (`platform/init.sql`), `Makefile` & `platform/manage.py`, Prometheus/SLO/Grafana/Langfuse, review nhánh Data |
| **Cao Thanh Tùng** | `2A202603982` | `@TungCTT` | `feat/B-Data` (PR #6) | Generator xác định (`data/generator.py`), Debezium CDC, Pipeline Bronze/Silver/Contract/Gold/Publish + Qdrant docs, 2 DAG Airflow, review nhánh Platform |
| **Triệu Hải Đăng Trình** | `2A202603874` | `@DangTrinhdzZz` | `gateway` (PR #8) | LiteLLM (`gateway/litellm.yaml`), `shared/auth.py` + `shared/rbac.py`, 3 MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions`), `research-agent` A2A, review nhánh Agent |
| **Phạm Thế Hùng** | `2A202603778` | `@thehung1406` | `agent` (PR #9 / Issue #5) | `agent-api` (LangGraph Postgres memory, HITL, idempotency, strict LiteLLM MCP proxy, Langfuse trace + `traceparent`), `sandbox-runner` cứng hóa, bộ test chấp nhận 10 case (`tests/acceptance.py`), unit/regression tests, CP5/CP7 evidence, ảnh Grafana/Langfuse & báo cáo, review nhánh Gateway |
