# TV2-D30 — Tổng Duyệt, Báo Cáo Test Không Đạt, Phiếu Nghiệm Thu DB & Hỗ Trợ Trình Bày

> **Owner:** TV2 (Phạm Minh Tuấn) · **Snapshot nền:** Commit `3dd51dc52bf81b26d47f8d10dbdcd7191ab70d68` (D29) trên nhánh `tv2/TV2-D01-booking-command`.  
> **Phạm vi bằng chứng hiện có:** `LOCAL` / `FAKE+LOCAL` (5 PostgreSQL 16-alpine Docker containers + JUnit/JDBC fixtures). Đối chiếu 5 DB sau demo & log G8 của TV6 đang ở trạng thái **`BLOCKED_INTEGRATION`**.

---

## Phần C — Báo cáo các test / hạng mục không đạt, bị chặn hoặc giới hạn mức bằng chứng (D18–D30)

*(Phân loại: `(1)` Lỗi sản phẩm cần sửa · `(2)` Lỗi test · `(3)` Bị chặn bởi hạ tầng / nhóm khác · `(4)` Giới hạn mức bằng chứng `FAKE+LOCAL`)*

| Phân loại | Tên test / kịch bản | Nguồn log | Lý do & Hiện trạng | Ảnh hưởng nghiệm thu | Người xử lý |
|---|---|---|---|---|---|
| **(3) Bị chặn** | Đối chiếu 5 DB sau demo & đối chiếu log G8 (`tickets`/`request_results` vs log G8) | `TV2-D30-result.log` | Chưa có cụm 5 laptop chạy thật và chưa có log G8 của TV6 trong repo (`artifacts/evidence/G8` không tồn tại). | Không thể ký `ACCEPTED` cho hạng mục *Nhất quán 5 DB sau demo*; ghi `BLOCKED_INTEGRATION`. | **TV6** (+ cả nhóm) |
| **(3) Bị chặn** | `CrashReplayTest.test13_realProcessKill_skippedNotRun` (`Skipped`) | `TV2-D22-result.log`, `TV2-D27-result.log` | Cần tiến trình Backend + Raft thực tế (TV4/TV5/TV6) và kịch bản kill process thật (`SIGKILL`). | Chưa chứng minh kill tiến trình JVM thật ngoài JUnit proxy crash. | **TV4, TV5, TV6** |
| **(3) Bị chặn** | `FailoverIdempotencyTest.test14_liveCluster_skippedNotRun` (`Skipped`) | `TV2-D27-result.log` | Cần cụm 5 Node TCP + bầu Leader + reconnect thật (TV3/TV4/TV5/TV6). | Chưa chứng minh retry đổi Leader qua socket TCP 5 Node thật. | **TV3, TV4, TV5, TV6** |
| **(3) Bị chặn** | Cấu hình PostgreSQL LAN 5 laptop theo inventory D24 & reset thật trên 5 máy | `TV2-D25-result.log`, `TV2-D28-result.log`, `TV2-D29-result.log` | Thiếu file inventory D24 của TV6; cụm 5 laptop chưa launch thực tế. | Mới kiểm chứng ở mức 5 container trên 1 máy dev (`LOCAL`). | **TV6** |
| **(3) Bị chặn** | Tình huống đầy đĩa / lỗi quyền ghi trong Runbook Persistence | `TV2-D29-notes.md` | Đánh dấu `CHƯA KIỂM thực tế` (chưa inject full disk/permission denied thật trên PG). | Giới hạn vận hành khi gặp lỗi phần cứng/quyền OS thật. | **TV6, TV2** |
| **(4) Giới hạn mức** | Toàn bộ AC01–AC04, AC08, AC10 trên DB/Booking (`ConcurrentBookingTest`, `DbCatchupConsistencyTest`, `CrashReplayTest`, `FailoverIdempotencyTest`, `BridgeTest`, `RaftApplyAdapterTest`) | `TV2-D18`, `D20`, `D21`, `D22`, `D27`, `D30` | Test xanh `0` failures trên **PostgreSQL thật**, nhưng phần Raft/TCP/Failover dùng `FakeRaft`, `FakeCommitSource`, `FakeLeaderProvider` hoặc proxy JDBC (`FAKE+LOCAL`). | Chỉ xác nhận đúng logic state-machine + JDBC + PostgreSQL; **không** thay thế test 5 Node thật. | **TV3, TV4, TV5, TV6** |
| **(1)/(2) Rủi ro tích hợp** | Lệch key cấu hình LAN: `configs/lan/node-1.properties` dùng `db.*` còn `DbConfig` đọc env `DB_*` | `TV2-D25-result.log` | Chưa thống nhất nạp `.properties` hay env vars khi launch LAN (đã báo TV6/TV3, không tự sửa). | Có thể lỗi khởi động kết nối DB nếu TV6 không truyền đủ biến môi trường `DB_*`. | **TV6, TV3** |

*(Ghi chú: Không có test unit/JDBC nào của TV2 bị `FAIL` hay `flaky` ở snapshot D27–D30; lỗi cú pháp `com<#` ở dòng 1 của `database/compare-5db.ps1` phát hiện tại D27 đã được sửa tại D28 theo xác nhận của TV2.)*

---

## Phần D — Phiếu Nghiệm Thu Phần Database & Persistence (TV2)

| STT | Hạng mục nghiệm thu | Bằng chứng (đường dẫn log) | Mức bằng chứng | Trạng thái |
|---:|---|---|---|---|
| 1 | Schema đóng băng đúng manifest (`schema-v1`: `V1` + `V2`, structure hash `b1d434fd...`) | `artifacts/evidence/D28/TV2-D28-result.log`, `docs/implementation/TV2-D28-schema-freeze.md` | `LOCAL` | **ACCEPTED** |
| 2 | Seed dữ liệu chuẩn (`SE-001`, đúng 10 ghế `G01`–`G10` `AVAILABLE`, `tickets=0`) | `artifacts/evidence/D25/TV2-D25-result.log`, `D27/TV2-D27-result.log` | `LOCAL` | **ACCEPTED** |
| 3 | Apply nguyên tử (`tickets`/`seats`/`request_results`/`business_events` + `lastApplied` cùng transaction) | `artifacts/evidence/D22/TV2-D22-result.log`, `D27/TV2-D27-result.log` (`AtomicApplyTest`, `JdbcCommittedCommandApplierTest`) | `LOCAL` | **ACCEPTED** |
| 4 | Idempotency & `intent_fingerprint` (`REQUEST_ID_CONFLICT` khi đổi payload) | `artifacts/evidence/D27/TV2-D27-result.log` (`JdbcRequestResultStoreTest`, `BridgeTest`, `GetRequestResultHandlerTest`) | `LOCAL` | **ACCEPTED** |
| 5 | Rollback khi lỗi giữa apply (proxy fault injection, không để dữ liệu nửa chừng) | `artifacts/evidence/D27/TV2-D27-result.log` (`AtomicApplyTest`, `CancelTest`, `JdbcRaftStorageTest`) | `LOCAL` | **ACCEPTED** |
| 6 | Crash sau PostgreSQL `COMMIT` + replay an toàn | `artifacts/evidence/D22/TV2-D22-result.log`, `D27/TV2-D27-result.log` (`CrashReplayTest`: 12 PASS, 1 `realProcessKill` skip) | `FAKE+LOCAL` | **ACCEPTED_WITH_LIMITATIONS** *(chưa kill JVM thật)* |
| 7 | Catch-up follower (`lastApplied` tiến tuần tự, gap fail-closed) | `artifacts/evidence/D21/TV2-D21-result.log`, `D30/TV2-D30-result.log` (`DbCatchupConsistencyTest`, `D30EvidenceHarness`) | `FAKE+LOCAL` | **ACCEPTED_WITH_LIMITATIONS** *(dùng `FakeCommitSource`)* |
| 8 | Failover & retry cùng `requestId` qua Leader mới | `artifacts/evidence/D27/TV2-D27-result.log` (`FailoverIdempotencyTest`: 13 PASS, 1 `liveCluster` skip) | `FAKE+LOCAL` | **ACCEPTED_WITH_LIMITATIONS** *(dùng `FakeLeaderProvider`)* |
| 9 | Bất biến `<= 1` vé `ACTIVE` mỗi ghế (`ux_one_active_ticket_per_seat` + `ConcurrentBookingTest`) | `artifacts/evidence/D18/TV2-D18-result.log`, `D27/TV2-D27-result.log` | `FAKE+LOCAL` | **ACCEPTED_WITH_LIMITATIONS** *(chưa chạy 6 Client qua 5 Node thật)* |
| 10 | Nhất quán 5 DB sau demo & đối chiếu log G8 | `artifacts/evidence/D30/TV2-D30-result.log` (Phần B) | `N/A` | **BLOCKED_INTEGRATION** *(chưa có cụm demo & log G8)* |
| 11 | Runbook Persistence (backup, restore kiểm tra, `READ ONLY` inspect, xử lý lỗi DB) | `docs/implementation/TV2-D29-notes.md`, `artifacts/evidence/D29/TV2-D29-result.log` | `LOCAL` | **ACCEPTED_WITH_LIMITATIONS** *(đầy đĩa/quyền OS `CHƯA KIỂM`)* |

- **Đề xuất kết luận tổng:** **ACCEPTED_WITH_LIMITATIONS** ở mức thành phần DB/Persistence cục bộ (`LOCAL` / `FAKE+LOCAL`); **CHƯA NGHIỆM THU MỨC TOÀN CỤM DEMO** do hạng mục đối chiếu 5 DB sau demo & G8 đang ở trạng thái `BLOCKED_INTEGRATION`.

### Phần xác nhận chữ ký (để trống cho người ký trực tiếp)
- **Người lập (TV2 — Database & Persistence):** Phạm Minh Tuấn · Chữ ký: `____________________` · Ngày ký: `____/____/2026`
- **Người rà soát / Điều phối (TV6 — Integration/QA):** `____________________` · Chữ ký: `____________________` · Ngày ký: `____/____/2026`
- **Đại diện Nhóm / Giảng viên hướng dẫn:** `____________________` · Chữ ký: `____________________` · Ngày ký: `____/____/2026`

---

## Phần E — Tài liệu hỗ trợ trình bày trước Hội đồng

### 1. Vì sao hệ thống bảo đảm Consistency (`<= 1` vé `ACTIVE` mỗi ghế)
1. **Tuần tự hóa qua Raft log + Apply đơn luồng theo `logIndex`:** Mọi lệnh `BOOK`/`CANCEL` chỉ được apply sau khi đạt quorum 3/5 và theo đúng thứ tự `index == lastApplied + 1` ([05-BOOKING-DATABASE.md](file:///d:/ok/HTPT/HTPT/docs/specs/05-BOOKING-DATABASE.md) §3, §5).
2. **Ràng buộc cứng tại PostgreSQL:** Partial unique index `ux_one_active_ticket_per_seat ON tickets(trip_id, seat_id) WHERE status = 'ACTIVE'` và `CHECK` trên bảng `seats` đảm bảo ở tầng DB vật lý không thể tồn tại 2 vé `ACTIVE` cho cùng ghế `G01`–`G10` (`SchemaMigrationTest`, `ConcurrentBookingTest` trong `TV2-D18`, `TV2-D27`).
3. **Quy tắc đối chiếu 5 DB (`compare-db.sql` + `compare-5db.ps1`):**
   - **Cùng `lastApplied` ⇒ cùng `state_hash`** (tính từ `seats`, `tickets`, `request_results`). Nếu khác là **`DIVERGENCE`**.
   - **Node có `lastApplied` thấp hơn ⇒ `LAG`** (đang catch-up hợp lệ, tuyệt đối không so `state_hash` với node đi trước rồi kết luận phân kỳ).
4. **Cách chạy checker trước hội đồng:**
   ```powershell
   $env:DB_PASSWORD = "<MAT_KHAU_POSTGRES>"
   powershell -ExecutionPolicy Bypass -File database\compare-5db.ps1 -NodesFile <file-cau-hinh-5-node> -PollRetries 5 -PollIntervalSeconds 3
   ```
   - Đọc dòng cuối: `CONCLUSION: CONSISTENT (exit=0)` = 5 DB đồng nhất hoàn toàn; `2` = `DIVERGENCE`; `3` = `LAG_UNRESOLVED`; `4` = `UNREACHABLE`; `5` = `CHECK_FAILED`.

### 2. Vì sao hệ thống bảo đảm Atomic Apply & An toàn khi Crash
1. **Một SQL transaction duy nhất:** `JdbcBookingRepository.applyAtomically` khóa `raft_apply_progress` (`FOR UPDATE`), cập nhật `seats`/`tickets`, ghi `request_results` (kèm `intent_fingerprint` SHA-256), `business_events`, và tăng `last_applied = i` rồi `COMMIT` cùng lúc (`AtomicApplyTest` trong `TV2-D27-result.log`).
2. **Crash trước `COMMIT`:** Transaction rollback toàn bộ, `last_applied` giữ nguyên, replay lại từ `last_applied + 1` sẽ thực thi sạch sẽ (`CrashReplayTest.test02_cp1_crashBeforeCommit_rollsBackCompletely` trong `TV2-D22-result.log`).
3. **Crash ngay sau `COMMIT` (trước khi trả ACK cho Client):** Dữ liệu và `last_applied` đã bền vững; khi restart `DbStateLoader` đặt `commitIndex = lastApplied`, replay bỏ qua prefix đã apply (`CrashReplayTest.test01`, `test03`). Client nhận `UNKNOWN` giữ nguyên `requestId` để tra cứu (`GET_REQUEST_RESULT`) hoặc retry cùng payload → nhận lại đúng kết quả gốc (`CrashReplayTest.test04`, `test06`; `FailoverIdempotencyTest.test01`).

### 3. Kịch bản demo SQL chỉ đọc nhanh trước hội đồng (không sửa DB)
```powershell
# 1. Đối chiếu toàn cụm 5 DB bằng 1 lệnh
powershell -ExecutionPolicy Bypass -File database\compare-5db.ps1 -NodesFile <file-lan> -PollRetries 3

# 2. Kiểm tra bất biến trên 1 node cụ thể (không có >1 vé ACTIVE, seats khớp tickets)
psql -h <IP> -p <PORT> -U railway -d <DB> -q -t -A -F "|" -f database\compare-db.sql
```

### 4. Câu hỏi hội đồng có thể hỏi & Câu trả lời trung thực
- **Hỏi:** *Nếu 2 client đặt cùng ghế G05 đúng lúc Leader cũ vừa crash sau khi commit thì có bị cấp 2 vé không?*  
  **Trả lời:** Không. Nếu entry đã commit trước khi Leader cũ crash, Leader mới sẽ giữ entry đó trong log; khi apply lại hoặc khi client retry với cùng `requestId`, `request_results` + `ux_one_active_ticket_per_seat` đảm bảo chỉ có tối đa 1 vé `ACTIVE`, client còn lại nhận `APPLIED_REJECTED (SEAT_ALREADY_BOOKED)`.
- **Hỏi:** *Nếu mất 1 node hoàn toàn (hỏng ổ đĩa/mất volume) thì có cắm máy trắng vào tự đồng bộ toàn bộ từ đầu được không?*  
  **Trả lời (trung thực):** Baseline v1 hiện **chưa hỗ trợ `InstallSnapshot`** (`04-RAFT.md` §1, §12). Nếu mất hẳn volume của 1 node, không được tự ý xóa volume rồi ghép lại vào cụm đang chạy (tránh nguy cơ double-vote cùng term); cần chạy cụm ở 4/5 (vẫn đủ quorum 3/5) hoặc dừng cụm để reset đồng bộ 5 node theo runbook D28/D29.
- **Hỏi:** *Các kiểm thử DB đã chạy trên 5 laptop thật ngoài LAN chưa?*  
  **Trả lời (trung thực):** Các test của TV2 đã chạy trên PostgreSQL 16 thật (5 container Docker cục bộ, mức `LOCAL` / `FAKE+LOCAL` với `FakeRaft`/`FakeCommitSource`/`FakeLeaderProvider`). Phần tích hợp 5 laptop thật và đối chiếu sau demo G8 hiện là `BLOCKED_INTEGRATION` do chưa chạy cụm thật cùng TV3/TV4/TV5/TV6.

### 5. Danh sách "KHÔNG NÊN NÓI" khi trình bày
- **KHÔNG nói:** "Đã kiểm thử 5 laptop LAN thật và chạy demo G8 xong xuôi" *(chưa có bằng chứng G8/LAN 5 máy)*.
- **KHÔNG nói:** "Hệ thống có `InstallSnapshot` tự khôi phục node mất trắng ổ đĩa" *(SPEC-04 ghi rõ chưa hỗ trợ)*.
- **KHÔNG nói:** "Test JUnit `ConcurrentBookingTest` / `FailoverIdempotencyTest` là test 5 Node Raft thật" *(chúng dùng `FakeRaft` / `FakeLeaderProvider` + PostgreSQL thật)*.
- **KHÔNG nói:** "Không bao giờ có `UNKNOWN` ở Client" *(Client vẫn nhận `UNKNOWN` khi timeout/rớt mạng, và giải quyết an toàn bằng `GET_REQUEST_RESULT` / retry cùng `requestId`)*.

