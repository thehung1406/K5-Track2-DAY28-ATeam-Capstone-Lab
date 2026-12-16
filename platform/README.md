# Hướng dẫn chạy nhánh `platform` (Platform + Observability)

Yêu cầu: Docker Compose v2.24+ (Linux containers), Python 3.10+, tối thiểu 12 GiB RAM và 6 CPU cấp cho Docker. `Makefile` gọi chung `platform/manage.py` nên chạy đồng nhất trên Linux, macOS và Windows PowerShell (`make <mục_tiêu>` hoặc `python platform/manage.py <mục_tiêu>`).

## 1. Khởi chạy riêng phần Hạ tầng lõi (CP1) & Quan sát (CP6) trên nhánh `platform`

```sh
python -m pip install huggingface_hub
make init
make obs
```

- `make init`: sinh ngẫu nhiên toàn bộ mật khẩu/khóa hex 64 ký tự vào `.env` (idempotent, giữ nguyên giá trị cũ nếu đã tồn tại) và ghi token scrape vào `.work/scrape/` cho Prometheus.
- `make models`: tải mô hình đa ngôn ngữ 384 chiều `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` (ghim revision) vào `./models/embed` một lần duy nhất.
- `make core`: dựng `postgres` (`pgvector`, `wal_level=logical`, 5 DB, 7 role tối thiểu quyền, schema `crm`/`erp`/`serving`, publication `day28_publication`), `minio` (3 bucket `lake`, `artifacts`, `langfuse`), `vllm-embedding` (offline trên mạng nội bộ `models`) và `qdrant` (bật `api-key`).
- `make obs`: chạy `make core` rồi dựng thêm `clickhouse`, `redis`, `langfuse-web`, `langfuse-worker`, `prometheus` và `grafana`.

## 2. Quy ước ghép các nhánh thành hệ thống 22 container

`compose.yaml` khai báo đúng **22 dịch vụ chạy dài hạn** ở profile mặc định (cùng 2 tác vụ khởi tạo `seed-data`, `register-cdc` trong profile `init` để không treo `docker compose up --wait`):

| Nhánh | Đầu vào tích hợp mà `make up` kiểm tra và khởi chạy |
|---|---|
| **Data** (`feat/B-Data`) | `pipeline/Dockerfile`, `data/seed_db.py`, `data/debezium/register.sh` + `connector.json`, DAG tại `airflow/dags/`. Chia sẻ volume `generated` giữa `seed-data` và `pipeline` cho `documents.jsonl`. |
| **Gateway** (`gateway`) | `gateway/litellm.yaml` và `Dockerfile` trong `gateway/{mcp-data,mcp-knowledge,mcp-actions,research-agent}/`. `manage.py` tự động cấp idempotent 4 virtual key có ngân sách (`agent-api` $1.0, `research-agent` $0.5, `pipeline` $1.0, `mcp-knowledge` $1.0) qua LiteLLM `/key/generate`. |
| **Agent** (`agent`) | `Dockerfile` trong `agent/{agent-api,sandbox-runner}/`, bộ kiểm thử `tests/acceptance.py` (hoặc `tests/test_acceptance.py`). Mỗi lượt `/chat` gửi trace `agent-chat` kèm span công cụ lên Langfuse. |
| **Người chạy** | File `.llm.env` (quyền 600, gitignored) chứa biến khóa mô hình và `LLM_MODEL` cho LiteLLM. |

Các mục tiêu `Makefile` đầy đủ theo `docs/SERVICES.md`:

```sh
make models   # Tải mô hình embedding 384 chiều vào ./models/embed (chỉ 1 lần)
make up       # Khởi động idempotent toàn bộ 22 container theo thứ tự phụ thuộc
make test     # Chạy 10 case chấp nhận + quét log đảm bảo không lộ khóa
make verify   # Tự kiểm CP1 + CP6 (10/10 target up, >= 12 panel có dữ liệu, trace agent-chat)
make verify-alerts  # Dừng pipeline thật, quan sát hai alert rồi khởi động lại (khoảng 17 phút)
make status   # Xem trạng thái toàn bộ container
make stop     # Tạm dừng container
make down     # Gỡ container & mạng (giữ volume; thêm `docker compose down -v` khi thử máy trống CP7)
```

Lần đầu chạy, `make init` sinh `AIRFLOW_ADMIN_PASSWORD` trong `.env`. Bước khởi tạo Airflow tạo tài khoản web `admin` hoặc thay mật khẩu rỗng từ bản cũ. Tài khoản đã có mật khẩu hợp lệ tiếp tục dùng mật khẩu hiện tại. Compose chờ cả Langfuse web và worker healthy trước khi khởi động LiteLLM.

## 3. Đối chiếu bằng chứng CP1 & CP6

- **CP1 (`evidence/cp1-core.txt`)**: kiểm tra `wal_level=logical`, extension `vector`, 5 DB, 7 role tối thiểu quyền (`agent_app` chỉ `INSERT` trên `erp.credit_requests`, không `UPDATE`/`DELETE`), publication `day28_publication`, 3 bucket MinIO (`lake`, `artifacts`, `langfuse`), Qdrant trả `401` khi thiếu `api-key` và `200` khi có `api-key`, `vllm-embedding` trả vector đúng `384` chiều.
- **CP6 (`evidence/cp6-observability.txt`)**:
  - `promtool check config` và `promtool test rules slo.test.yml` kiểm chứng 7 rule SLO (`day28:chat_availability_1h`, `day28:chat_p95_5m`, `ChatAvailabilityLow`, `ChatLatencyHigh`, `PipelineStalled`, `PipelineErrors`, `ScrapeDown`), bao gồm trường hợp nguồn nhàn rỗi có nhịp tim `bronze` không báo giả.
  - Chạy `make verify-alerts` khi pipeline, Kafka, MinIO và Prometheus đang hoạt động. Script gọi bước bronze, dừng pipeline, chờ cả hai cảnh báo firing, khởi động lại rồi xác nhận cả hai trở về inactive. Bằng chứng chạy với pipeline của nhánh Data nằm trong [log vòng đời cảnh báo](../evidence/cp6-observability-live.txt).
  - Grafana tại cổng 28105 nạp datasource Prometheus và dashboard 15 panel. `make verify` kiểm tra số panel có mẫu hữu hạn và trạng thái của cả 10 target sau khi ghép nhánh.
  - Trace ở mục 5 của [bằng chứng CP6](../evidence/cp6-observability.txt) được gửi trực tiếp qua API ingestion để kiểm đường lưu trữ Langfuse. Nghiệm thu tích hợp cần trace do Agent API sinh khi xử lý một lượt chat thật.
  - Các lần khởi tạo trên volume mới, kiểm tra tài khoản Airflow và cấp virtual key được ghi trong [kết quả khởi động phần platform](../evidence/cp7-platform.txt).

### Ghép nhánh Gateway

Bốn image Gateway dùng thư mục gốc repo làm build context để lấy được `gateway/`, `shared/` và `research_agent/`. Compose khởi chạy ba MCP qua `platform/mcp_observability.py`. Bộ khởi chạy dùng chính FastMCP của Gateway, thêm `/health`, `/metrics` và đếm lượt gọi theo tên công cụ và lượt từ chối theo vai trò. Research agent dùng hai endpoint có sẵn.

Lần tích hợp với Data `a4be4ed` và Gateway `d03c5b8` đã đo được 8/10 target UP và 12/15 panel trên dashboard Grafana có dữ liệu hữu hạn sau khi tạo lưu lượng thật. Hai target còn lại là `agent-api` và `sandbox-runner` của issue #5. Xem [kết quả đo Prometheus và phép thử MCP](../evidence/cp6-observability-gateway.txt).
