# TV5-D30: Tổng duyệt Failover và Bàn giao (Raft Election + Recovery)

## 1. Thông tin Task & Ranh giới nghiệm thu
- **Mã task:** `TV5-D30`
- **Phân hệ:** Raft Election + Recovery (`TV5`)
- **Mục tiêu:**
  1. Tổng duyệt chuỗi **tắt Leader 1 lần → bầu Leader mới → bật lại Node cũ → trình bày diễn biến `term` / `leader` & catch-up**.
  2. Chạy xác nhận bộ **Election / Rejoin / Restart release tests** sau bản đóng băng `TV5-D28` và tài liệu thuyết minh [`TV5-D29-notes.md`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/docs/implementation/TV5-D29-notes.md).
  3. Chốt danh sách **lỗi & hạng mục tồn đọng** bàn giao trước buổi demo `G8`.
- **Điều kiện đầu vào:** Election release [`TV5-D28-notes.md`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/docs/implementation/TV5-D28-notes.md) + Demo notes [`TV5-D29-notes.md`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/docs/implementation/TV5-D29-notes.md).
- **Trạng thái mã nguồn:** [`RaftElectionService.java`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/backend-node/src/main/java/vn/nhom6/railway/raft/election/RaftElectionService.java) giữ nguyên bản đóng băng `TV5-D28` (không phát sinh sửa đổi code sau freeze).
- **Phân tách nghiệm thu (`AGENTS.md §6`):**
  - **Election/Rejoin/Failover/Restart Release Tests (Java + Real Loopback TCP + Fake LAN Drill + Trace Replay):** **PASS** (đã chạy và lưu log tại [`TV5-D30-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D30/TV5-D30-result.log)).
  - **G8 Physical Failover trên 6 laptop LAN thật:** **TÁCH RIÊNG (`NOT_RUN` trong sandbox Linux hiện tại)** — thực hiện trực tiếp khi ráp 6 laptop LAN ở buổi bảo vệ `G8`.

---

## 2. Kết quả tổng duyệt "Tắt Leader 1 lần → Bật lại Node cũ → Trình bày Term / Leader"

### 2.1. Kiểm chứng trên bộ Release Tests thực chạy ở phiên D30 (commit `de781bb`)

| Kịch bản kiểm chứng | Bộ test / Script đã chạy | Kết quả thực tế | Ý nghĩa đối với tổng duyệt |
|---|---|---|---|
| **Tắt Leader + 1 Follower (3/5) & Bật lại Node cũ (5/5) qua 10 TCP sockets thật** | `FiveNodeTcpConsensusIntegrationTest` | **PASS** (`1/1`, `2.985 s`) | Chứng minh dây chuyền production `ElectionRuntime` + `NodeMain` tự bầu Leader ban đầu (`term >= 1`), bán `G01` + `G05` (6 client: 1 `CONFIRMED`, 5 `SEAT_ALREADY_BOOKED`), tắt Leader → 3/5 bầu Leader mới (`term` tăng) & bán `G06`, tắt tiếp còn 2/5 → chặn `G07`, bật lại 3 nút cũ (gồm Leader cũ) → tất cả hội tụ `G01` & `G06`. |
| **Leader cũ quay lại, step-down & sửa uncommitted suffix** | `RejoinTest` | **PASS** (`14/14`, `0.777 s`) | Chứng minh Leader cũ nhận heartbeat / `APPEND_ENTRIES` / response mang `term` cao hơn → `observeHigherTerm` lưu bền `(higherTerm, null)` → `LeadershipGuard` khóa callback cũ → TV4 `LogConflictResolver` sửa suffix mồ côi nhưng giữ nguyên prefix đã commit. |
| **Tắt Leader & Failover nhiều đời** | `LeaderFailoverTest` | **PASS** (`12/12`, `0.031 s`) | Kiểm chứng tắt Leader (`node-1@term=1 -> node-2@term=2 -> node-3@term=3`), idempotency `requestId` qua failover, `NOT_LEADER` + `leaderHint`, mất quorum 2/5 chặn ghi. |
| **Restart Candidate / Follower / Leader** | `ElectionRestartTest` | **PASS in-memory (`14/14`)**; `4` JDBC tests `SKIPPED` (do shell không có PG; đã pass `18/18` với PG16 tại `D28`) | Khẳng định `currentTerm` không giảm, giữ `votedFor` (không vote 2 lần cùng term), không xóa `raft_log` cũ, re-arm `ElectionTimer` đúng quy tắc SPEC-04 §3.1. |
| **An toàn bầu cử & Đóng băng Production** | `ElectionSafetyReviewTest` (`10/10`) + `ElectionFreezeTest` (`4/4`) + `NetworkPartitionElectionTest` (`16/16`) + `RaftElectionLanTest` (`15/15`) + `ElectionChaosTest` (`2/2` + `1` JDBC skipped) + `StepDownTest` (`5/5`) | **PASS** (`98` run, `0` fail, `5` JDBC skipped) | Xác nhận 0 regression trên toàn bộ bất biến `PROP-01..06` và chặn mock ở `RuntimeMode.PRODUCTION`. |
| **Toàn bộ `shared` + `backend-node`** | `mvn -B -ntp -pl backend-node -am test` & `mvn -B -ntp -pl shared test` | **PASS** (`shared`: `39/39`; `backend-node`: `1362` run, `0` fail, `146` skipped env/PG/Docker) | Toàn bộ codebase backend + protocol build và chạy test sạch trước bàn giao. |
| **Diễn tập LAN 5 endpoint (`StopLeaderAction`) & Replay Trace** | `scripts/test-election-lan.py --mode fake` & `--mode replay` | **PASS** (exit `0`) | Tắt Leader động `node-3@term=5` → `node-1@term=6` (`4/5`), tắt tiếp còn `2/5` (`0 LEADER`), bật lại `5/5` (`node-2@term=9`, `commit=15`). |

### 2.2. Kịch bản trình bày chuẩn `term` / `leader` khi tắt Leader 1 lần & bật lại Node cũ tại G8

Người trình bày (`TV5`) dùng đúng khung 4 mốc thời gian này khi thao tác theo checklist ở [`TV5-D29-notes.md`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/docs/implementation/TV5-D29-notes.md):

1. **Mốc 1 — Trước khi tắt Leader (`5/5` khỏe mạnh):**
   - Dùng `.\scripts\select-leader.ps1` (hoặc nhìn Cluster Monitor) chỉ rõ Leader động hiện tại — giả sử `node-3` ở `term = T`, `commitIndex = lastApplied = K`.
   - Nhấn mạnh: *4 nút còn lại (`node-1, 2, 4, 5`) là Follower đang nhận heartbeat mỗi `150 ms`.*
2. **Mốc 2 — Chủ động tắt Leader 1 lần (`stop-node.ps1 -TargetLeader` hoặc `docker stop -t 10 railway-backend-<leaderId>`):**
   - Trong `500..1000 ms` (`electionTimeout`), các Follower mất heartbeat của `node-3`.
   - Một ứng viên (ví dụ `node-1`) tăng `currentTerm` từ `T → T+1`, persist `(T+1, self)` vào `raft_meta`, gom đủ **≥ 3/5 phiếu** (`REQUIRED_VOTES = 3`) và trở thành **Leader mới tại `term = T+1`**.
   - Đặt 1 vé test (vd `G03`) → `CONFIRMED`, `commitIndex` tăng lên `K+1` (hoặc `K+2` tính cả `NO_OP`).
3. **Mốc 3 — Bật lại Node Leader cũ (`restart-node.ps1 -NodeId <oldLeaderId> -WaitStatus` hoặc `docker start`):**
   - `node-3` khởi động lại đọc PostgreSQL (`DbStateLoader ... bootstrapType=RESTART`), nạp nguyên `currentTerm = T`, `votedFor = node-3`, `lastApplied = K` (không về `term = 0`, không xóa `raft_log`).
   - Khi nhận `APPEND_ENTRIES` từ Leader mới (`node-1` ở `term = T+1 > T`): `node-3` kích hoạt `observeHigherTerm(T+1)`, cập nhật `role = FOLLOWER`, `leaderId = node-1`, vô hiệu hóa quyền Leader cũ qua `LeadershipGuard`, rồi nhận log `K+1..` từ `node-1` và apply vào PostgreSQL riêng cho đến khi `lastApplied == commitIndex` (`SYNCED`).
4. **Mốc 4 — Kiểm tra sau bật lại:**
   - Cụm có đúng **1 Leader duy nhất (`node-1` ở `term = T+1`)**, `node-3` là `FOLLOWER`, 5/5 Node có cùng số ghế đã bán (`SE-001`) và không có vé trùng `ACTIVE`.

---

## 3. Chốt danh sách lỗi & hạng mục tồn đọng khi bàn giao (`Handover Register`)

### 3.1. Lỗi P0/P1 trong phân hệ Raft Election + Recovery (`TV5`)
- **0 lỗi P0 mở:** Toàn bộ `P0-1..P0-5` và `P1-1..P1-3` phát hiện tại rà soát `TV5-D27` đã được sửa triệt để và khóa hồi quy qua `ElectionSafetyReviewTest` (`10/10 PASS`) và `ElectionFreezeTest` (`4/4 PASS`).

### 3.2. Các tồn đọng / giới hạn đã chốt toàn cụm cần lưu ý khi bảo vệ G8

| Mã | Mức độ | Owner | Mô tả tồn đọng (đã xác minh từ code & evidence D24–D28) | Cách xử lý / Quy tắc an toàn khi demo G8 |
|---|---|---|---|---|
| `RAFT-OPEN-01` | **P1** | `TV4` + `TV5` + `TV6` | **Chính sách Follower mất trắng đĩa (`lost-disk`):** Nếu 1 Node bị xóa sạch dữ liệu DB rồi khởi động lại với cùng `nodeId` trong khi Leader vẫn giữ `matchIndex` cũ, chưa có giao thức auto-reseed riêng (`TV4-D27-result.log`). | **Không** chạy `down -v` hay xóa volume/DB của 1 Node lẻ (`TV2-D28-schema-freeze.md §3`); chỉ tắt/bật nguyên container + volume. |
| `RAFT-OPEN-02` | **P1** | `TV4` | **Dọn waiter `RaftApplyAdapter.awaitIndex` & rà `NO_OP`:** Waiter removal khi timeout/cancel và phối hợp callback trên `ElectionRuntime` (`TV4-D27-result.log`, `TV4-D28-notes.md`). | Không ảnh hưởng luồng demo bình thường; theo dõi log `RAFT-APPLY` và `TIMEOUT_UNKNOWN`. |
| `RAFT-OPEN-03` | **Ngoài v1** | `TV4` + `TV5` | **Log Compaction / Snapshot:** Chưa triển khai theo đúng phạm vi `SPEC-00 §4` & `SPEC-04 §1` (không thuộc baseline v1). | Trình bày rõ với giảng viên đây là mở rộng ngoài phạm vi v1. |
| `DEP-D27-01` | **P1** | `TV2` | **Handler `CANCEL_TICKET` trên `BookingRequestHandler`:** Chưa đăng ký handler hủy vé trên server (`BookingRequestHandlerTest` khẳng định `hasHandler(CANCEL_TICKET) == false`, `TV1-D28-fix-list.md`). | Khi demo luồng thật, tập trung **đặt vé (`BOOK_TICKET`), tranh chấp `G05`, failover, mất quorum `2/5`, tra cứu `GET_REQUEST_RESULT`**; không tuyên bố P1 `CANCEL_TICKET` chạy live nếu TV2 chưa bật. |
| `DEP-D27-02` | **P1** | `TV2` + `TV3` | **`GET_TICKET_HISTORY` wire DTO:** Chưa khóa DTO lịch sử nâng cao trong `shared` (`TV1-D28-fix-list.md`). | UI Client hiển thị vé `CONFIRMED` từ Journal cục bộ, mục truy vấn nâng cao khóa nhãn `BLOCKED/P1`. |
| `DEP-D27-03` | **Blocker G8 LAN** | `TV6` + `TV3` + Cả nhóm | **IP LAN placeholder & bộ offline Docker:** `configs/lan/node-1..5.properties`, `client-lan.properties`, `lan-inventory-placeholder.json` còn IP mẫu `192.168.10.11..15`; chưa build/export `railway-images.tar` cho 5 laptop LAN (`TV6-D24-notes.md`, `TV6-D26-result.log`). | Trước giờ G8: đo IP thật 6 laptop, cập nhật cấu hình LAN cục bộ, nạp image đồng nhất trên 5 laptop, kiểm tra `test-election-lan.py --mode live` & `g6-lan-fault.ps1 -Mode Live`. |
| `ENV-PG-LOCAL` | **Môi trường** | Vận hành test | Khi chạy Maven không có PostgreSQL/Docker (`RAILWAY_TEST_JDBC_URL` trống), các test JDBC (`5` trong election, tổng `146` trong `backend-node`) tự `SKIPPED`. | Chạy với Docker `postgres:16` để kích hoạt `-Drailway.requirePostgres=true` (đã xác nhận `801/801 PASS` tại `TV5-D28-result.log`). |

---

## 4. Kết luận bàn giao TV5
- Mã nguồn `backend-node/**/raft/election/**` (trọng tâm [`RaftElectionService.java`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/backend-node/src/main/java/vn/nhom6/railway/raft/election/RaftElectionService.java)), bộ tài liệu thuyết minh [`TV5-D29-notes.md`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/docs/implementation/TV5-D29-notes.md), và bằng chứng kiểm thử [`TV5-D30-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D30/TV5-D30-result.log) đã sẵn sàng cho buổi tổng duyệt & bảo vệ **G8**.
- Phần **failover trên 6 laptop LAN vật lý thật (G8)** được ghi nhận rõ là tách riêng tại buổi demo trực tiếp trên 6 laptop, không suy diễn PASS từ môi trường sandbox đơn máy.
