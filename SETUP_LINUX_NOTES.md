# Ghi chú setup trên máy Linux (Ubuntu 24.04)

Repo gốc viết cho macOS + Docker Desktop. Máy này chạy Docker Engine trên Ubuntu nên
đã phải sửa 4 chỗ. Ghi lại để sau này rebuild / làm lại lab không bị lặp lỗi.

## 1. Những gì đã sửa

| # | File | Thay đổi | Lý do |
|---|------|----------|-------|
| 1 | `docker-compose.yml` | `sqlserver` map port `14330:1433` (thay vì `1433:1433`) | Port 1433 trên host đã bị container `mssql_container` của project khác chiếm |
| 2 | `dbt/profiles.yml` | `server: sqlserver` (thay vì `host.docker.internal`) | `host.docker.internal` chỉ có trên Docker Desktop Mac/Windows, Linux không resolve |
| 3 | `docker-compose.yml` | `group_add: ["983"]` cho `airflow-webserver` + `airflow-scheduler` | `/var/run/docker.sock` thuộc group `docker` GID 983; image Airflow tạo group `docker` GID khác nên DAG bị `permission denied` khi `docker exec` |
| 4 | (cách chạy lệnh) | dùng `docker compose` thay `docker-compose` | Máy không cài binary `docker-compose` standalone |

File backup trước khi sửa: `docker-compose.yml.bak.linux`, `dbt/profiles.yml.bak.linux`.

## 2. Thông tin kết nối

| Dịch vụ | Địa chỉ | Tài khoản |
|---|---|---|
| SQL Server (từ host / VS Code) | `localhost,14330` | `imrandbtnew` / `Imran@12345` hoặc `sa` / `YourStrong@Passw0rd` |
| SQL Server (trong compose network) | `sqlserver:1433` | như trên |
| Airflow UI | http://localhost:8080 | `admin` / `admin` |
| Postgres (metadata) | `postgres:5432` (không publish ra host) | `airflow` / `airflow` |

> Nếu muốn dùng lại port 1433 cho project này: `docker stop mssql_container` rồi đổi
> `14330:1433` về `1433:1433` trong `docker-compose.yml`.

## 3. Trạng thái sau setup

- 5 container: `sqlserver`, `postgres`, `airflow-webserver`, `airflow-scheduler`, `dbt` — đều Up.
- Database `AdventureWorks2014` đã restore, login `imrandbtnew` có role `db_owner`.
- dbt: 10 models (bronze view / silver + gold table) và 18 tests — PASS toàn bộ.
- Airflow: user `admin` đã tạo; DAG `dbt_transform` parse OK, chạy thử end-to-end thành công.
- DAG đang **paused** (mặc định). Bật khi cần chạy theo lịch 5 phút:

```bash
docker compose exec airflow-scheduler airflow dags unpause dbt_transform
# hoặc bật toggle trong UI
```

## 4. Lệnh thường dùng

```bash
docker compose ps                     # trạng thái
docker compose logs -f                # xem log
docker compose exec dbt dbt run       # chạy models
docker compose exec dbt dbt test      # chạy tests
docker compose exec dbt dbt debug     # kiểm tra kết nối
docker compose exec sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P 'YourStrong@Passw0rd' -Q "SELECT name FROM sys.databases"
docker compose down                   # tắt (giữ data)
docker compose down -v                # tắt + xoá data (phải restore lại DB)
```

## 5. Lưu ý

- Lần đầu `docker compose up`, `airflow-scheduler` có thể chết vì chạy trước khi
  `airflow db init` xong. Nếu vậy: `docker compose run --rm --no-deps airflow-webserver airflow db init`
  rồi `docker compose up -d airflow-scheduler`.
- Script `sqlserver/restore_db.sh` có `sleep 20`; nếu SQL Server chưa sẵn sàng thì chạy lại.
- Image `sqlserver` tải `AdventureWorks2014.bak` (~47MB) lúc build, nên build cần internet.
