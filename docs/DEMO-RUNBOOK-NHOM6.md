# KỊCH BẢN DEMO & PHẢN BIỆN — HỆ THỐNG BÁN VÉ TÀU CAO TỐC PHÂN TÁN (NHÓM 6)

> **Đề bài:** *"6) Viết chương trình mô phỏng cho việc bán vé tàu cao tốc (với 10 số ghế), Xây dựng mô hình bản sao dữ liệu hoặc cụm dữ liệu để đảm bảo hệ thống vẫn hoạt động tốt trong mọi tình huống."*  
> **Thời lượng:** 10–15 phút | **Môi trường chính:** 6 Laptop LAN vật lý (5 Voter + 1 Monitor/Client) | **Dự phòng (Plan B):** Docker 10 container trên 1 máy  
> **Nguyên tắc demo:** Thao tác đặt/hủy vé & tắt/bật node **trực tiếp bằng tay**; không đọc lý thuyết suông — **bấm thật → chỉ ngay dòng log & Monitor vừa nhảy → giải thích ngắn gọn**.

---

## 1. Bố cục 3 cửa sổ trên màn hình chiếu (Laptop 6) & Phân công 6 thành viên

### 1.1. Bố cục 3 góc trên Laptop 6 (cắm máy chiếu)
```text
┌───────────────────────────────────────┬───────────────────────────────────────┐
│  [TRÊN TRÁI] JavaFX Cluster Monitor   │  [TRÊN PHẢI] JavaFX Desktop Client    │
│  • 5 card: node-1 .. node-5           │  • Sơ đồ 10 ghế chuyến SE-001 (G01-10)│
│  • Thấy ngay: ONLINE / OFFLINE,       │  • Đặt vé, Hủy vé, Tra cứu vé         │
│    Role (LEADER/FOLLOWER), Term,      │  • Pending Journal (khi UNKNOWN)      │
│    CommitIndex, LastApplied           │  • Tự động redirect sang Leader mới   │
├───────────────────────────────────────┴───────────────────────────────────────┤
│  [PHÍA DƯỚI] Live 5-Node Logs (lọc sạch heartbeat 150ms — chỉ hiện 4 nhóm)    │
│  • [RAFT-VOTE] / [RAFT] : Bầu cử 1/5 -> 2/5 -> 3/5 (MAJORITY!), Step-down     │
│  • [RAFT-COMMIT]        : Đạt đa số 3/5 ACK -> commitIndex tăng               │
│  • [DB-APPLY]           : Từng node ghi vào PostgreSQL độc lập của riêng mình │
│  • [BOOKING]            : Kết quả BOOK / CANCEL / REJECTED / NO_QUORUM        │
│  • DbStateLoader        : Nạp lại trạng thái bền vững từ DB khi restart       │
└───────────────────────────────────────────────────────────────────────────────┘
```

### 1.2. Phân công 6 thành viên khi chạy LAN thật
| Máy | Vai trò | Việc cần làm trong buổi demo |
|-----|---------|------------------------------|
| **Laptop 1..5** | 5 Backend Nodes (`node-1..node-5`) + 5 PostgreSQL 16 độc lập (`railway_node1..5`) | Mở sẵn cửa sổ terminal đang chạy `backend-node` (chữ to) để thấy log `[RAFT-VOTE]` / `[DB-APPLY]` của từng máy và bấm `Ctrl+C` (tắt node) / chạy lại (bật node) đúng theo hiệu lệnh từ Máy 6. |
| **Laptop 6** | **Người trình bày chính** (Monitor + Client + Log/Terminal) | Điều phối toàn bộ kịch bản, thao tác đặt/hủy vé trên JavaFX Client, đọc tên Leader trên Monitor để đồng đội tắt máy đó, chạy `run-6-clients.ps1` tranh ghế `G05` và đối chiếu 5 DB PostgreSQL. |

---

## 2. Lệnh khởi động nhanh (Trước khi giảng viên vào 5 phút)

### Cách A — Chạy dự phòng 1 máy (Docker 10 container = 5 Backend + 5 PostgreSQL 16)
Chỉ cần **1 lệnh duy nhất** mở trọn bộ Docker + JavaFX Monitor + JavaFX Client + cửa sổ Live 5-Node Logs:
```bash
./scripts/start-demo-local.sh
```
- **Reset sạch về 10 ghế trống** trước khi bắt đầu chấm:
  ```bash
  docker compose -f docker/compose.dev.yml --profile nodes down -v
  docker compose -f docker/compose.dev.yml --profile nodes up -d
  ```
- **Nếu chỉ muốn mở lại cửa sổ Live 5-Node Logs:**
  ```bash
  ./scripts/watch-demo-logs.sh
  ```
- **Lệnh tắt / bật từng node bằng tay (khi dùng Docker):**
  ```bash
  docker stop railway-backend-node-3     # Tắt node-3 (giống bấm Ctrl+C trên Laptop 3)
  docker start railway-backend-node-3    # Bật lại node-3 (giống khởi động lại Laptop 3)
  ```

### Cách B — Chạy 6 Laptop LAN vật lý thật
1. Reset sạch 5 DB về 10 ghế trống: `.\scripts\demo-reset-all.ps1` (hoặc chạy `V1__schema.sql` + `V2__seed.sql` trên từng máy).
2. Trên Laptop 1..5: khởi động từng `backend-node` bằng cấu hình `configs/lan/node-1..5.properties` (đã điền IP LAN thật).
3. Trên Laptop 6:
   - Mở Monitor: `mvn -pl desktop-monitor javafx:run`
   - Mở Client: `mvn -pl desktop-client javafx:run`
   - Kiểm tra Monitor thấy đủ **5/5 ONLINE**, **1 LEADER**, **4 FOLLOWER**, cùng 1 `Term`.

> **Plan B nếu Wi-Fi/LAN phòng học trục trặc quá 2 phút:** Chuyển ngay sang cụm 10 container Docker trên Laptop 6 (`./scripts/start-demo-local.sh`), giải thích ngắn gọn với giảng viên: *"Cụm Docker chạy đúng cùng mã nguồn 5 JVM độc lập + 5 PostgreSQL 16 độc lập, hoàn toàn không dùng chung database."*

---

## 3. Timeline Demo từng phút (12 phút — Phủ đủ 100% Case)

### PHA 0 — Mở đầu & Kiến trúc cụm bản sao (00:00 – 01:00)
- **Thao tác:** Chỉ vào 5 laptop (hoặc `docker ps` 10 container) và cửa sổ **Monitor** góc trên trái.
- **Lời thoại mẫu:**
  > *"Thưa thầy/cô, hệ thống bán vé tàu cao tốc 10 ghế (`SE-001`, ghế `G01..G10`) của Nhóm 6 xây dựng theo mô hình cụm đồng thuận **Raft gồm 5 Backend Node độc lập**, mỗi node sở hữu **1 PostgreSQL 16 riêng** — tuyệt đối không dùng chung DB. Laptop 6 chỉ đóng vai trò **Client + Monitor (non-voter)**, không tham gia bỏ phiếu. Toàn bộ giao tiếp dùng **Java TCP Socket** đóng khung 4-byte length-prefix + JSON, không dùng HTTP/REST."*

---

### PHA 1 — Đặt vé bình thường + Nhân bản 5 DB + Redirect Follower (01:00 – 02:30)
**Case bao phủ:** `AC01` (`GET_SEATS` qua `NO_OP` read barrier), `AC02` (`BOOK_TICKET` qua Raft), `AC04` (Follower trả `NOT_LEADER` + `leaderHint`), `AC10` (Idempotency theo `requestId`).

- **Thao tác:**
  1. Trên **JavaFX Client** (trên phải): bấm **Làm mới** → 10 ghế `G01..G10` đều xanh (`AVAILABLE`).
  2. Chọn ghế **`G02`**, nhập tên hành khách (vd: `Nguyen Van A`), bấm **Đặt vé** → nhận **`CONFIRMED`**.
  3. **Chỉ xuống cửa sổ Live Logs** cho giảng viên thấy rõ dữ liệu được nhân bản sang cả 5 DB độc lập:
     ```text
     [RAFT-COMMIT] node=node-4 term=1 commitIndex=2 (quorum 3/5 ACK)
     [BOOKING]     node=node-4 BOOK seat=G02 passenger=Nguyen Van A req=... -> CONFIRMED ticket=... logIdx=2
     [DB-APPLY]    node=node-4 logIdx=2 BOOK seat=G02 passenger=Nguyen Van A -> APPLIED_TO_POSTGRES
     [DB-APPLY]    node=node-1 logIdx=2 BOOK seat=G02 passenger=Nguyen Van A -> APPLIED_TO_POSTGRES
     [DB-APPLY]    node=node-2 logIdx=2 BOOK seat=G02 passenger=Nguyen Van A -> APPLIED_TO_POSTGRES
     [DB-APPLY]    node=node-3 logIdx=2 BOOK seat=G02 passenger=Nguyen Van A -> APPLIED_TO_POSTGRES
     [DB-APPLY]    node=node-5 logIdx=2 BOOK seat=G02 passenger=Nguyen Van A -> APPLIED_TO_POSTGRES
     ```
- **Lời thoại mẫu:**
  > *"Khi em đặt ghế `G02`, Leader nhân bản lệnh sang các Follower qua TCP; chỉ khi đủ **3/5 ACK (`[RAFT-COMMIT]`)** mới commit và trả `CONFIRMED`. Ngay sau đó thầy/cô thấy cả **5 dòng `[DB-APPLY]`** từ `node-1` đến `node-5` — mỗi bản sao tự ghi xuống PostgreSQL riêng của mình. Nếu Client gửi nhầm vào Follower, Follower trả `NOT_LEADER` kèm `leaderHint` để Client tự chuyển hướng sang Leader mà vẫn giữ nguyên `requestId`."*

---

### PHA 2 — 6 Client tranh nhau đặt cùng 1 ghế `G05` (02:30 – 04:00)
**Case bao phủ:** `AC03` (Chống bán trùng vé — Double-Booking = 0).

- **Thao tác:**
  1. Chạy script bắn **6 client đồng thời** vào đúng ghế **`G05`**:
     - **LAN (Windows):** `.\scripts\run-6-clients.ps1`
     - **Docker (Linux/macOS):**
       ```bash
       python3 -c '
       import concurrent.futures, datetime, json, socket, struct, uuid
       def rpc(port, t, p):
           raw = json.dumps({"protocolVersion":1,"messageId":str(uuid.uuid4()),"correlationId":None,"type":t,"senderId":"race","sentAt":datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),"payload":p}).encode()
           with socket.create_connection(("127.0.0.1", port), timeout=6) as s:
               s.sendall(struct.pack(">I", len(raw)) + raw)
               n = struct.unpack(">I", s.recv(4))[0]
               buf = b""
               while len(buf) < n: buf += s.recv(n - len(buf))
               return json.loads(buf)
       leader_port = next(p for p in range(9101, 9106) if rpc(p, "NODE_STATUS", {})["payload"]["role"] == "LEADER")
       with concurrent.futures.ThreadPoolExecutor(6) as ex:
           for i, r in enumerate(ex.map(lambda i: rpc(leader_port, "BOOK_TICKET", {"requestId":str(uuid.uuid4()),"tripId":"SE-001","seatId":"G05","passengerName":f"Khach-{i}"}), range(1,7)), 1):
               print(f"Client-{i}:", r["payload"]["outcome"], r["payload"].get("reasonCode") or r["payload"].get("ticketId"))
       '
       ```
  2. Chỉ vào kết quả + cửa sổ **Live Logs**: **đúng 1 `CONFIRMED`**, **5 `REJECTED (SEAT_ALREADY_BOOKED)`**.
  3. Bấm **Làm mới** trên Client: ghế `G05` chuyển đỏ (`BOOKED`), duy nhất 1 khách thắng.

---

### PHA 3 — Hủy vé (`CANCEL_TICKET`), Đặt lại & Lịch sử (`GET_TICKET_HISTORY`) (04:00 – 05:30)
**Case bao phủ:** `SPEC-03 §4.3` (`CANCEL_TICKET`), `SPEC-03 §4.5` (`GET_TICKET_HISTORY`), đặt lại ghế sau khi hủy.

- **Thao tác:**
  1. Trên **JavaFX Client** → tab **Tra cứu / Vé của tôi**: chọn vé ghế **`G02`** → bấm **Hủy vé** → nhận `CONFIRMED`.
  2. Chỉ vào Live Logs thấy `[BOOKING] CANCEL ... -> CONFIRMED` và 5 dòng `[DB-APPLY] CANCEL ... -> APPLIED_TO_POSTGRES`; ghế `G02` quay về xanh **`AVAILABLE`**.
  3. Đặt lại ghế **`G02`** cho hành khách mới (vd: `Tran Thi B`) → **`CONFIRMED`** với `ticketId` mới.

---

### PHA 4 — ĐIỂM NHẤN: Leader Die (còn 4/5) → 4 Node kia bầu nhau như thế nào? (05:30 – 08:00)
**Case bao phủ:** `AC05A` / `AC07` (Leader Crash, tự bầu cử đa số 3/5, không mất vé đã bán).

- **Thao tác:**
  1. Chỉ lên **Monitor**: *"Hiện Leader là `node-X` ở `Term = T`."*
  2. Tắt trực tiếp `node-X`:
     - **LAN:** Thành viên cầm **Laptop `node-X`** bấm **`Ctrl+C`** ngay trước mặt giảng viên.
     - **Docker:** Gõ `docker stop railway-backend-node-X`.
  3. **Chỉ đồng thời Monitor + Live Logs (chỉ mất ~1–2 giây):**
     - Trên **Monitor**: `node-X` chuyển đỏ (`OFFLINE`), 1 trong 4 node còn lại lên **`LEADER`** ở **`Term = T + 1`**.
     - Trên **Live Logs**: giảng viên nhìn thấy trực tiếp từng phiếu bầu chạy ra:
       ```text
       [RAFT-VOTE] node=node-5 ELECTION_START term=1->2 role=CANDIDATE votes=1/5
       [RAFT-VOTE] node=node-1 VOTE_GRANTED to=node-5 term=2 currentTerm=2
       [RAFT-VOTE] node=node-2 VOTE_GRANTED to=node-5 term=2 currentTerm=2
       [RAFT-VOTE] node=node-5 VOTE_RECEIVED from=node-1 term=2 votes=2/5
       [RAFT-VOTE] node=node-5 VOTE_RECEIVED from=node-2 term=2 votes=3/5 (MAJORITY!)
       [RAFT]      node=node-5 role=LEADER term=2
       ```
  4. Trên **JavaFX Client**, đặt ngay ghế **`G03`** → nhận **`CONFIRMED`** bình thường, các vé `G02`, `G05` cũ vẫn còn nguyên!
- **Lời thoại 4 bước gọn gàng khi chỉ vào log bầu cử:**
  > *"Khi `node-X` sập, các Follower mất Heartbeat (150ms). Sau Election Timeout ngẫu nhiên 500–1000ms, node hết giờ trước sẽ:*
  > 1. *Tăng `term`, tự bỏ phiếu cho mình (`votes=1/5`) và ghi bền `(term, votedFor)` xuống PostgreSQL trước khi gửi mạng (`ELECTION_START`).*
  > 2. *Gửi `REQUEST_VOTE` kèm chỉ số log mới nhất cho các node còn lại.*
  > 3. *Mỗi Follower chỉ cấp phiếu (`VOTE_GRANTED`) tối đa 1 lần mỗi term và chỉ bầu cho ứng viên có log mới nhất (đảm bảo Leader mới có đủ vé đã bán).*
  > 4. *Đủ **3/5 phiếu (`MAJORITY!`)** → lập tức lên `LEADER`, và như thầy/cô thấy em vừa đặt ghế `G03` thành công ngay trên Leader mới!"*

---

### PHA 5 — Tắt Node thứ 2 (còn 3/5) → Tắt Node thứ 3 (còn 2/5: KHÔNG BÁN VÉ!) (08:00 – 10:00)
**Case bao phủ:** `AC05B` (3/5 vẫn bán vé), `AC06` (2/5 mất đa số — chặn bán vé).

- **Thao tác:**
  1. Tắt thêm **1 Follower** (còn **3/5 ONLINE**).
     - Đặt thử ghế **`G04`** trên Client → **`CONFIRMED`** (3/5 vẫn đạt đa số!).
  2. Tắt thêm **1 node nữa** (chỉ còn **2/5 ONLINE**, 3 node OFFLINE).
     - Đặt thử ghế **`G06`** trên Client → **KHÔNG BAO GIỜ trả `CONFIRMED`** (Client báo lỗi `NO_QUORUM` hoặc `UNKNOWN / TIMEOUT_UNKNOWN`, ghế `G06` **không chuyển sang `BOOKED`**).
     - Chỉ vào **Live Logs**: thấy `[BOOKING] ... -> NO_QUORUM (<3/5, khong ban ve)` hoặc các node còn lại chỉ gom được tối đa `votes=2/5` nên không bao giờ có `(MAJORITY!)`.
- **Lời thoại ăn điểm ("Tại sao 2/5 không bán vé?"):**
  > *"Với cụm 5 voter cố định, ngưỡng đa số là $\lfloor 5/2 \rfloor + 1 = \mathbf{3/5}$. Hai tập bất kỳ $\ge 3$ nút luôn giao nhau ít nhất 1 nút ($3 + 3 - 5 = 1$). Nếu cho phép nhóm **2/5** bán vé, thì khi mạng bị chia đôi thành nhánh 3 nút và nhánh 2 nút, nhánh 3 nút bán ghế `G06` cho khách A và nhánh 2 nút cũng bán ghế `G06` cho khách B → **bán trùng vé (Split-Brain)**.*
  > *Do đó hệ thống ưu tiên **Consistency (CP)**: khi còn `< 3/5`, cụm cố ý không commit giao dịch mới, thà tạm ngưng bán vé còn hơn bán trùng."*

---

### PHA 6 — Bật lại cả 3 Node đã tắt (Rejoin 5/5) & Đối chiếu 5 DB PostgreSQL (10:00 – 12:00)
**Case bao phủ:** `AC08` / `AC09` (Rejoin, Old Leader step-down, tự động catch-up, hội tụ 5/5 DB).

- **Thao tác:**
  1. Bật lại cả 3 node vừa tắt (**LAN:** chạy lại 3 laptop | **Docker:** `docker start railway-backend-node-...`).
  2. **Chỉ vào Monitor & Live Logs:**
     - `DbStateLoader`: các node bật lại nạp đúng `currentTerm`, `votedFor`, `lastApplied` từ PostgreSQL bền vững (không mất dữ liệu cũ).
     - Leader cũ thấy `term` cao hơn → `[RAFT-VOTE] STEP_DOWN -> FOLLOWER` (không tranh quyền).
     - Các node bị lỡ giao dịch tự động kéo log còn thiếu và in `[DB-APPLY] ... BOOK seat=G03/G04 -> APPLIED_TO_POSTGRES` cho tới khi `lastApplied` của **cả 5 node bằng nhau**.
  3. **Chốt hạ bằng câu SQL kiểm chứng cả 5 PostgreSQL độc lập:**
     - **Docker:**
       ```bash
       for i in 1 2 3 4 5; do
         echo "=== PG node-$i (railway_node$i) ==="
         docker exec railway-postgres-$i psql -U railway -d railway_node$i -At -F "|" -c \
           "SELECT seat_id, status, COALESCE(current_ticket_id,'') FROM seats WHERE status='BOOKED' ORDER BY seat_id;"
       done
       ```
     - **LAN (chạy trên từng laptop hoặc từ Máy 6):**
       ```sql
       SELECT seat_id, status, current_ticket_id FROM seats WHERE status = 'BOOKED' ORDER BY seat_id;
       SELECT seat_id, COUNT(*) FROM tickets WHERE status = 'ACTIVE' GROUP BY seat_id HAVING COUNT(*) > 1;
       ```
  4. Khẳng định: **Cả 5 DB độc lập khớp nhau 100% từng `ticketId` (`G02`, `G03`, `G04`, `G05`), ghế `G06` vẫn `AVAILABLE`, và số ghế trùng = `0`.**

---

## 4. Bộ Q&A — 7 câu hỏi xoáy giảng viên hay hỏi nhất

| # | Câu hỏi giảng viên hay hỏi | Trả lời ngắn gọn, trúng trọng tâm |
|---|----------------------------|----------------------------------|
| **1** | *"Nếu 2 node hết election timeout cùng lúc và chia phiếu (Split Vote) thì sao?"* | Mỗi node random timeout trong `500..1000 ms` để hạn chế trùng. Nếu vẫn hòa phiếu (vd 2–2), không ai đạt `3/5` trong term đó → hết vòng timeout, các node tự tăng `term + 1` và bầu lại với timeout ngẫu nhiên mới cho tới khi 1 node đạt 3/5. |
| **2** | *"Leader cũ chết khi vừa ghi 1 vé vào log nhưng chưa gửi kịp sang Follower, lúc bật lại thì vé đó đi đâu?"* | Vì chưa đạt 3/5 nên vé đó chưa `commit` và Client chưa từng nhận `CONFIRMED`. Khi Leader cũ bật lại, Leader mới ghi đè phần log chưa commit đó theo nguyên tắc Log Matching của Raft. |
| **3** | *"Khách bấm đặt vé đúng lúc Leader sập giữa chừng → Client bị Timeout, bấm đặt lại có bị thành 2 vé không?"* | Không. Trước khi gửi mạng, Client sinh `requestId` (UUID) và lưu vào **Pending Journal** trên đĩa. Khi timeout, UI gắn trạng thái **`UNKNOWN`**. Bấm **Tra cứu** (`GET_REQUEST_RESULT`) hoặc **Gửi lại** cùng `requestId`, Leader mới tra bảng `request_results`: nếu đã commit trước khi sập sẽ trả lại đúng `ticketId` cũ, không tạo vé thứ 2. Nếu đổi sang ghế khác mà cố dùng `requestId` cũ, server chặn bằng `REQUEST_ID_CONFLICT`. |
| **4** | *"Tại sao `GET_SEATS` cũng phải đi qua Leader và `NO_OP` read barrier? Đọc từ Follower cho nhanh không được à?"* | Đọc từ Follower hoặc Leader cũ bị cô lập có thể gặp **stale read** (thấy ghế `G05` còn trống dù thực tế đã bán). Chạy `NO_OP` read barrier qua đa số `3/5` đảm bảo Leader vẫn còn quorum và dữ liệu luôn mới nhất (**linearizable**). |
| **5** | *"Tắt Laptop 6 (Monitor + Client) thì cụm 5 node có bị ảnh hưởng hay mất quorum không?"* | Không. Laptop 6 là **non-voter**, không nằm trong tập `VOTERS = [node-1..node-5]`. Tắt Laptop 6 cụm vẫn còn đủ 5/5 voter. |
| **6** | *"Mất điện 1 node rồi bật lại, lỡ nó quên mình đã bầu ai ở term 5 rồi bầu người khác thì sao?"* | Không thể xảy ra vì `(current_term, voted_for)` và `raft_log` được **commit xuống PostgreSQL (`raft_meta`, `raft_log`) TRƯỚC khi trả lời RPC**. Khi khởi động lại, `DbStateLoader` nạp lại từ DB nên không bao giờ tụt term hay vote 2 lần trong cùng 1 term. |
| **7** | *"Nhóm đã kiểm thử tự động những gì ngoài phần demo tay này?"* | Đã chạy trọn bộ **1.815 test tự động** trên 5 module Maven (`0 fail, 0 error`), bao gồm **144 test JDBC trên PostgreSQL 16 thật** và bộ kiểm thử E2E 10 container Docker phủ đủ `AC01–AC10`, `CANCEL_TICKET`, `GET_TICKET_HISTORY`. |

---

## 5. Tài liệu & Script liên quan trong Repo
- Mở trọn bộ 3 cửa sổ demo local (Docker): [`scripts/start-demo-local.sh`](../scripts/start-demo-local.sh)
- Xem Live 5-Node Logs (lọc sạch heartbeat): [`scripts/watch-demo-logs.sh`](../scripts/watch-demo-logs.sh)
- Sơ đồ tuần tự `Term 4 → 5`, Majority Vote 3/5 & giải thích 2/5: [`docs/implementation/TV5-D29-notes.md`](implementation/TV5-D29-notes.md)
- Tổng duyệt failover & tồn đọng: [`docs/implementation/TV5-D30-notes.md`](implementation/TV5-D30-notes.md)
- Kịch bản kiểm thử chuẩn & Runbook 6 laptop LAN: [`docs/specs/07-TESTING.md`](specs/07-TESTING.md), [`docs/specs/08-DEPLOYMENT.md`](specs/08-DEPLOYMENT.md)
