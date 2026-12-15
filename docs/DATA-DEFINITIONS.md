# Định nghĩa dữ liệu & Hợp đồng giao tiếp Phần B (Data & Lakehouse)

Tài liệu này bổ sung các định nghĩa nhất quán và hợp đồng tích hợp giữa phần **B. Data & Lakehouse** (`feat/B-Data`) với các phần khác của hệ thống `vin-day28`.

## 1. Định nghĩa chỉ số Gold & Serving

- **`confirmed_order_count`**: số lượng đơn hàng trong `silver.orders` thuộc khách hàng đó có `status IN ('confirmed', 'paid')`.
- **`confirmed_total_vnd`**: tổng `amount_vnd` (VND) của các đơn hàng thuộc khách hàng đó có `status IN ('confirmed', 'paid')`.
- **`open_credit_requests`**: số lượng yêu cầu hạn mức trong `silver.credit_requests` thuộc khách hàng đó có `status = 'submitted'`.
- **`gold_version`**: số nguyên phiên bản Delta của bảng `gold/account_facts` đang được công bố trong `s3://lake/manifests/latest.json`.

Định nghĩa trên được áp dụng thống nhất tại cả 3 nơi:
1. Bảng Delta `gold/account_facts` và `gold/region_summary`
2. Bảng Postgres `serving.account_features`
3. Kết quả trả về của `GET /facts/{account_id}` và `GET /gold/region_summary`

## 2. Schema Postgres (`capstone`) và Quy tắc ràng buộc

| Bảng | Khóa chính / Khóa ngoại | Ghi chú thiết kế |
|---|---|---|
| `crm.accounts` | `id text PK` (`C-xxxx`) | Không đặt `CHECK` trần hạn mức theo phân khúc tại Postgres để cho phép kịch bản kiểm thử tiêm dữ liệu vượt trần đi qua CDC -> Silver -> Contract YAML trả HTTP `422` + `quarantine`. |
| `erp.orders` | `id text PK` (`O-xxxx`), `account_id REFERENCES crm.accounts(id) ON DELETE CASCADE` | `ON DELETE CASCADE` đảm bảo khi xóa một khách hàng ở nguồn thì các bản ghi phụ thuộc cũng phát sự kiện xóa qua Debezium CDC và mất khỏi Gold. |
| `erp.credit_requests` | `id text PK` (`R-xxxx`), `account_id REFERENCES crm.accounts(id) ON DELETE CASCADE`, `idempotency_key text UNIQUE` | Hỗ trợ idempotent từ `mcp-actions`. |
| `serving.account_features` | `account_id text PK` | Đồng bộ trong 1 transaction từ `gold/account_facts` kèm `gold_version` và `published_at`. |

Trần hạn mức theo phân khúc (được kiểm tra ở Data Contract trên Silver và trong bộ sinh dữ liệu):
- `sme`: `<= 400.000.000` VND
- `mid`: `<= 2.000.000.000` VND
- `enterprise`: `<= 10.000.000.000` VND

## 3. Hợp đồng giao tiếp với `platform` và các nhánh khác

| Thành phần | Tên service / Port host | Mạng Docker | Biến `.env` liên quan |
|---|---|---|---|
| Debezium Connect | `connect` (`127.0.0.1:28115 -> 8083`) | `core-net` | `CDC_PASSWORD` |
| CDC Registrar | `register-cdc` (one-shot thoát mã `0`) | `core-net` | `CDC_PASSWORD` |
| Data Pipeline | `pipeline` (`127.0.0.1:28116 -> 8000`) | `core-net`, `obs-net`, `agents-net` | `PIPELINE_TOKEN`, `INGEST_DB_PASSWORD`, `MINIO_ROOT_PASSWORD`, `QDRANT_API_KEY`, `LITELLM_MASTER_KEY` (hoặc virtual key) |
| Airflow | `airflow-webserver` (`127.0.0.1:28102 -> 8080`), `airflow-scheduler` | `core-net` | `AIRFLOW_DB_PASSWORD`, `PIPELINE_TOKEN` |

- `pipeline` mở `GET /health` và `GET /metrics` không yêu cầu Bearer token để Prometheus scrape trên `obs-net` (`pipeline:8000/metrics`).
- Mọi endpoint `POST /steps/*` và `GET /publication`, `/facts/*`, `/gold/*`, `/tables`, `/lineage/*` yêu cầu `Authorization: Bearer <PIPELINE_TOKEN>`.
