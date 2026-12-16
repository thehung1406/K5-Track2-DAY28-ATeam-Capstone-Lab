# Capstone Day 28 · Trợ lý dữ liệu nội bộ (A-Team)

Nhóm 4 thành viên dựng nền tảng **Trợ lý dữ liệu nội bộ** chạy bằng Docker Compose (`vin-day28`, 22 container dài hạn + các tác vụ khởi tạo một lần).

## Chạy nhanh từ máy trống (<= 10 lệnh)

```bash
git clone https://github.com/thehung1406/K5-Track2-DAY28-ATeam-Capstone-Lab.git
cd K5-Track2-DAY28-ATeam-Capstone-Lab
python -m pip install huggingface_hub
# Tạo .llm.env chứa khóa mô hình của bạn (chmod 600, đã gitignore), ví dụ:
# LLM_MODEL=openrouter/anthropic/claude-haiku-4.5
# LLM_API_KEY=<khoa_cua_nhom>
make up
make test
make verify
```

> Trên Windows PowerShell không có GNU `make`, thay `make <mục_tiêu>` bằng `python platform/manage.py <mục_tiêu>`. Xem chi tiết hạ tầng và quy ước ghép nhánh tại [platform/README.md](platform/README.md).

## Bảng cổng dịch vụ (chỉ bind `127.0.0.1`)

| Dịch vụ | Cổng host | Chức năng |
|---|---|---|
| `agent-api` | `127.0.0.1:28101` | FastAPI + LangGraph Agent API (`/chat`, `/chat/resume`, `/auth/login`, `/metrics`) |
| `airflow` | `127.0.0.1:28102` | Airflow Webserver điều phối 2 DAG (`cdc_lakehouse`, `docs_lakehouse`) |
| `minio` | `127.0.0.1:28103` / `28104` | S3 API (`lake`, `artifacts`, `langfuse`) / MinIO Console |
| `grafana` | `127.0.0.1:28105` | Dashboard SLO & quan sát (>= 12 panel, datasource Prometheus provisioning) |
| `prometheus` | `127.0.0.1:28106` | Thu thập `/metrics` 10/10 target + SLO recording & alert rules |
| `qdrant` | `127.0.0.1:28107` | Vector DB lưu tài liệu chính sách (bật `api-key`, lọc `min_role`) |
| `litellm` | `127.0.0.1:28108` | AI Gateway (`llm`, `embed`, `/mcp`, virtual keys có ngân sách) |
| `langfuse-web` | `127.0.0.1:28109` | Quản lý trace `agent-chat` và span công cụ (+ ClickHouse, Redis, MinIO) |
| `research-agent` | `127.0.0.1:28111` | A2A Research Agent (`/.well-known/agent-card.json`) |
| `mcp-data` | `127.0.0.1:28112` | MCP Server đọc CRM/ERP/Gold/Lineage |
| `mcp-knowledge` | `127.0.0.1:28113` | MCP Server tra cứu tài liệu chính sách |
| `mcp-actions` | `127.0.0.1:28114` | MCP Server tạo yêu cầu nâng hạn mức có `idempotency_key` |
| `connect` | `127.0.0.1:28115` | Debezium Kafka Connect đọc WAL từ Postgres |
| `pipeline` | `127.0.0.1:28116` | Dịch vụ Lakehouse Bronze -> Silver -> Contract -> Gold -> Publish |

Các dịch vụ nội bộ **không mở cổng host**: `postgres`, `kafka`, `vllm-embedding` (mạng `models` nội bộ), `sandbox-runner` (mạng `sandbox-net` nội bộ), `clickhouse`, `redis`, `langfuse-worker`, `scheduler`.

## Phân công thành viên

| Vai | Phụ trách | Nhánh | Phạm vi chính | Review chéo |
|---|---|---|---|---|
| **A · Platform + Observability** | Ngô Duy Khánh (`2A202603870`, `@dkhanhdev`) | `platform/NgoDuyKhanh-2A202603870` | Compose 22 container, mạng/volume/healthcheck, Postgres roles/schema, MinIO, `vllm-embedding`, Makefile, Prometheus/SLO, Grafana, Langfuse/ClickHouse/Redis | Review `data` (`@TungCTT`) |
| **B · Data + Lakehouse** | Cao Thanh Tùng (`2A202603982`, `@TungCTT`) | `feat/B-Data` | Generator xác định, Debezium CDC, Bronze/Silver/Contract/Gold/Publish, 2 DAG Airflow, Qdrant docs | Review `platform` (`@dkhanhdev`) |
| **C · Gateway + MCP + A2A** | Triệu Hải Đăng Trình (`2A202603874`, `@DangTrinhdzZz`) | `gateway` | LiteLLM (`llm`, `embed`, virtual keys, `/mcp`), JWT 2 lớp + RBAC, 3 MCP server, `research-agent` | Review `agent` (`@thehung1406`) |
| **D · Agent + Test + Báo cáo** | Phạm Thế Hùng (`2A202603778`, `@thehung1406`) | `agent` | `agent-api` (LangGraph Postgres memory + HITL), `sandbox-runner`, 10 case `make test`, báo cáo & demo | Review `gateway` (`@DangTrinhdzZz`) |

## Kiến trúc tổng quan

![Tổng quan kiến trúc](assets/diagrams/overview.png)

## Tài liệu đặc tả

1. [guides/00-SETUP-LAPTOP.md](guides/00-SETUP-LAPTOP.md) · Chuẩn bị môi trường, RAM/CPU, `.llm.env`
2. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/SERVICES.md](docs/SERVICES.md) · Kiến trúc 4 mặt phẳng, phiên bản, cổng
3. [docs/DATA-SPEC.md](docs/DATA-SPEC.md), [docs/API-SPEC.md](docs/API-SPEC.md) · Đặc tả dữ liệu, hợp đồng API và metrics
4. [guides/PHASES.md](guides/PHASES.md), [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md) · 7 chặng CP1–CP7 và 10 case chấp nhận
5. [RUBRIC.md](RUBRIC.md), [SUBMISSION.md](SUBMISSION.md), [TROUBLESHOOTING.md](TROUBLESHOOTING.md)
