# TV2-D29 — Runbook Persistence (Backup, Restore, Kiểm Tra Raft & Xử Lý Lỗi PostgreSQL)

> **Owner:** TV2 (Phạm Minh Tuấn) · **Cơ sở:** `schema-v1` đóng băng tại [TV2-D28-schema-freeze.md](file:///d:/ok/HTPT/HTPT/docs/implementation/TV2-D28-schema-freeze.md), [04-RAFT.md](file:///d:/ok/HTPT/HTPT/docs/specs/04-RAFT.md) §5–§9, [05-BOOKING-DATABASE.md](file:///d:/ok/HTPT/HTPT/docs/specs/05-BOOKING-DATABASE.md), [08-DEPLOYMENT.md](file:///d:/ok/HTPT/HTPT/docs/specs/08-DEPLOYMENT.md).  
> **Môi trường hướng dẫn:** Windows PowerShell 5.1 + Docker Desktop + `psql`. **Mật khẩu truyền qua `$env:PGPASSWORD` / `$env:DB_PASSWORD`, tuyệt đối không ghi vào file hay lệnh mẫu.**

---

> [!CAUTION]
> **KHÔNG ĐƯỢC XÓA VOLUME CỦA MỘT NODE TÙY TIỆN!**
> - Theo [04-RAFT.md](file:///d:/ok/HTPT/HTPT/docs/specs/04-RAFT.md) §2, §6, §9: `currentTerm`, `votedFor`, `raft_log` và `lastApplied` phải bền vững trên từng Node.
> - Nếu xóa volume của **1 Node** riêng lẻ rồi cho chạy lại với volume trắng:
>   1. Node mất `currentTerm`/`votedFor` đã lưu → **có thể bỏ phiếu cho hai candidate khác nhau trong cùng một term** (vi phạm an toàn Raft).
>   2. Node mất `raft_log` đã ACK hoặc lệch `lastApplied` so với cụm → có thể mất entry đã commit hoặc fail-closed khi `DbStateLoader` kiểm tra.
> - **Khi nào được phép xóa?** **CHỈ** khi thực hiện **reset CẢ CỤM 5 NODE ĐỒNG BỘ** (toàn bộ 5 node đã dừng, xác nhận xóa toàn bộ dữ liệu phiên trước) theo quy trình tại [TV2-D28-schema-freeze.md](file:///d:/ok/HTPT/HTPT/docs/implementation/TV2-D28-schema-freeze.md).
> - **Tính năng chưa hỗ trợ:** `InstallSnapshot` / log compaction và thay đổi thành viên Raft động hiện **CHƯA HỖ TRỢ** trong baseline v1 (`04-RAFT.md` §1, §12).

---

## 1. Khái niệm cần nhớ

Mỗi Backend Node (`node-1`..`node-5`) sở hữu **một PostgreSQL instance + một volume riêng** (`railway_pgdata1`..`railway_pgdata5` trong dev; `1 volume/laptop` ở LAN). Trong mỗi DB có hai nhóm bảng liên kết chặt với nhau:
- **Trạng thái Raft (`raft_meta`, `raft_log`):** lưu `currentTerm`, `votedFor` và log `(log_index, term, command_type, command_json)`. `JdbcRaftStorage` luôn **commit DB trước khi trả ACK** cho RPC `REQUEST_VOTE` / `APPEND_ENTRIES`.
- **Trạng thái nghiệp vụ & Checkpoint (`trips`, `seats`, `tickets`, `request_results`, `business_events`, `raft_apply_progress`):** `JdbcBookingRepository` cập nhật bảng nghiệp vụ, `request_results` và `raft_apply_progress.last_applied` **trong cùng một SQL transaction**.
- Khi khởi động lại, `DbStateLoader` đọc cả hai nhóm ở chế độ `READ ONLY` và đặt `initialCommitIndex = lastApplied` (không suy từ `lastLogIndex`). Nếu phát hiện lỗ hổng log, `lastApplied > lastLogIndex`, hoặc bảng nghiệp vụ sai lệch, node sẽ **fail closed**.

---

## 2. Backup dữ liệu Node

### 2A. Logical Backup bằng `pg_dump` (từng Node)
- **Khi nào dùng:** Cần sao lưu nhanh schema + dữ liệu (`raft_*`, `seats`, `tickets`, `request_results`) khi Node đang chạy hoặc đã dừng.
- **Điều kiện trước:** PostgreSQL container đang chạy và healthy. Lưu ý dùng `pg_dump` cùng major version (khuyên chạy trực tiếp trong container PG 16 để khớp server `16.15`).
- **Lệnh:**
  ```powershell
  $ts = Get-Date -Format "yyyyMMdd-HHmmss"
  # Ghi nhận lastApplied tại thời điểm backup
  docker exec railway-postgres-1 psql -U railway -d railway_node1 -t -A -c "SELECT last_applied FROM raft_apply_progress WHERE singleton=1;"
  # Dump toàn bộ schema + data
  docker exec railway-postgres-1 pg_dump -U railway -d railway_node1 --no-owner --no-acl > "backup-node1-$ts.sql"
  ```
- **Kết quả mong đợi:** File `.sql` khác 0 byte, exit code `0`.
- **Giới hạn:** Bản backup 1 node tại thời điểm cũ **không đại diện cho trạng thái cụm hiện tại** nếu cụm vẫn đang tiếp tục ghi.

### 2B. Physical Backup Docker Volume (`tar`)
- **Khi nào dùng:** Sao lưu toàn bộ thư mục dữ liệu PG (`/var/lib/postgresql/data`) trước khi bảo trì lớn.
- **Điều kiện trước:** **PHẢI dừng Backend Node và container PostgreSQL** tương ứng trước khi `tar` để file hệ thống nhất quán.
- **Lệnh:**
  ```powershell
  $ts = Get-Date -Format "yyyyMMdd-HHmmss"
  docker stop railway-backend-node-1 railway-postgres-1
  docker run --rm -v railway_pgdata1:/data:ro -v "${PWD}:/backup" alpine tar czf "/backup/pgdata1-$ts.tar.gz" -C /data .
  docker start railway-postgres-1
  ```
- **Cách kiểm:** Kiểm tra file `.tar.gz` tồn tại và `tar tzf` đọc được danh sách file.

---

## 3. Restore & Kiểm tra trên DB/Volume PHỤ (Không ghi đè Node đang chạy)

- **Khi nào dùng:** Kiểm tra file backup có đọc được và khớp manifest D28 không, hoặc chuẩn bị khôi phục sau sự cố.
- **Cảnh báo theo SPEC-04:** **KHÔNG ĐƯỢC LÀM** việc restore 1 node về bản backup cũ hơn (`currentTerm`/`votedFor`/`log` bị quay lui) rồi nối lại vào cụm đang chạy — điều này vi phạm Raft safety (có thể double-vote cùng term). Chỉ khôi phục đồng bộ khi **cả 5 node đều dừng** hoặc dùng để kiểm tra trên DB/volume **PHỤ**.
- **Lệnh kiểm tra bằng DB phụ (trên container PG phụ, ví dụ port `5448`):**
  ```powershell
  $env:PGPASSWORD = "<MAT_KHAU_POSTGRES>"
  psql -X -h 127.0.0.1 -p 5448 -U railway -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE d29_restore_check;"
  Get-Content "backup-node1-<ts>.sql" -Raw | psql -X -h 127.0.0.1 -p 5448 -U railway -d d29_restore_check -v ON_ERROR_STOP=1 -q
  ```
- **Cách kiểm sau restore:**
  1. Kiểm tra `database/compare-db.sql`: mọi `CHECK|*` phải `PASS`.
  2. Đối chiếu hash cấu trúc với manifest D28 (`b1d434fd832997059d5780fdf69729b21df0127d58b24c18cd953713c10b0632`).
  3. Khi kiểm đủ 5 bản khôi phục của 5 node: chạy `database\compare-5db.ps1` → `CONCLUSION: CONSISTENT (exit=0)`.

---

## 4. Xem `raft_meta` / `raft_log` (CHỈ ĐỌC)

- **Khi nào dùng:** Chẩn đoán term hiện tại, node đã vote cho ai, tiến độ `lastApplied` vs `raft_log` và `request_results`.
- **Cảnh báo:** **CHỈ dùng `SELECT` trong `BEGIN TRANSACTION READ ONLY`. Tuyệt đối KHÔNG `UPDATE`/`DELETE` tay trên `raft_meta`, `raft_log`, `raft_apply_progress`.**
- **Lệnh (`psql`):**
  ```sql
  BEGIN TRANSACTION READ ONLY;
  SELECT current_term, COALESCE(voted_for, 'NULL') AS voted_for FROM raft_meta WHERE singleton = 1;
  SELECT last_applied FROM raft_apply_progress WHERE singleton = 1;
  SELECT COUNT(*) AS total_entries, COALESCE(MIN(log_index),0) AS min_idx, COALESCE(MAX(log_index),0) AS max_idx FROM raft_log;
  -- Xem 10 entry cuối (có thể thêm WHERE log_index BETWEEN a AND b)
  SELECT log_index, term, command_type, COALESCE(command_json->>'requestId','NULL') AS request_id
  FROM raft_log ORDER BY log_index DESC LIMIT 10;
  -- Đối chiếu lastApplied với request_results
  SELECT (SELECT last_applied FROM raft_apply_progress WHERE singleton=1) AS last_applied,
         COALESCE((SELECT MAX(applied_log_index) FROM request_results),0) AS max_result_index;
  COMMIT;
  ```
- **Cách đọc kết quả:**
  - `last_applied <= max_idx`: bình thường (nếu `last_applied < max_idx` khi node đang catch-up/apply thì là bình thường).
  - `last_applied > max_idx` hoặc `log_index` bị nhảy cóc: **bất thường nghiêm trọng** (`DbStateLoader`/`JdbcRaftStorage` sẽ fail closed) → báo TV4/TV5 + TV2.

---

## 5. Xử lý khi DB lỗi

| Tình huống | Dấu hiệu / Hành vi theo SPEC & Code | Cách xác nhận | Khôi phục an toàn | Báo ai |
|---|---|---|---|---|
| **PG dừng / mất kết nối** | Backend log `SQLException` / `RaftStorageException`; node **fail closed**, không trả ACK RPC, không trả `CONFIRMED`. | `docker compose ps` hoặc `pg_isready` báo unreachable. | Khởi động lại PG (`docker start ...`), chờ `healthy`, rồi khởi động lại Node. Node tự đọc `lastApplied` và replay phần còn thiếu. **KHÔNG xóa volume.** | TV6 (hạ tầng), TV2 |
| **Lỗi apply giữa chừng** | Log `PostgreSQL committed-entry apply failed at index ...`; SQL transaction rollback toàn bộ (`seats`/`tickets`/`request_results`/`last_applied` không đổi nửa chừng). | Chạy `compare-db.sql`: mọi `CHECK` vẫn `PASS`, `lastApplied` không vượt quá dữ liệu. | Sửa nguyên nhân lỗi DB rồi khởi động lại/cho Raft retry apply tại `lastApplied + 1`. | TV2, TV4 |
| **Container chết / Crash máy** | Node hoặc PG container `Exited`. | `docker ps -a` | Bật lại PG trước, kiểm `pg_isready`, bật lại Backend Node. Cụm 4/5 hoặc 3/5 vẫn chạy; node quay lại tự catch-up. | TV6 |
| **Đầy đĩa / Lỗi quyền ghi** *(CHƯA KIỂM thực tế)* | PG log `No space left on device` hoặc `permission denied`; ghi thất bại, fail closed. | Kiểm tra `docker system df` / dung lượng ổ đĩa (`Get-PSDrive`), log PG (`docker logs`). | Giải phóng dung lượng / sửa quyền thư mục host trước khi bật lại PG; **không `docker volume prune` bừa bãi**. | TV6, TV2 |

---

## 6. Checklist & Quy tắc "Được làm / Không được làm"

### Checklist trước & sau thao tác
- [ ] Đã dừng Backend Node trước khi backup/restore mức volume (`tar`).
- [ ] Đã ghi nhận thời điểm, `nodeId`, và `last_applied` trước khi thao tác.
- [ ] Đã kiểm tra sau khôi phục bằng `compare-db.sql` / `compare-5db.ps1`.

| ĐƯỢC LÀM | KHÔNG ĐƯỢC LÀM |
|---|---|
| `SELECT` trong `READ ONLY` để kiểm tra `raft_*`, `seats`, `tickets`. | `UPDATE`/`DELETE` tay trên `raft_meta`, `raft_log`, `raft_apply_progress`. |
| `pg_dump` từng node và test restore vào DB/volume **PHỤ**. | Xóa volume của **1 node** riêng lẻ rồi cho chạy lại vào cụm đang sống. |
| Reset **cả 5 node đồng bộ** theo quy trình D28 khi toàn cụm đã dừng. | `docker volume rm` / `down -v` khi đang demo hoặc khi chưa dừng cả 5 node. |

**Đầu mối liên hệ:** Sự cố schema/SQL/apply → **TV2** · Sự cố election/log matching/catch-up → **TV4 / TV5** · Sự cố Docker/mạng/LAN/máy chủ → **TV6**.

