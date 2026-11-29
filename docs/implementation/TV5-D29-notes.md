# TV5-D29: Chuẩn bị thuyết minh Raft Election + Recovery (Term 4→5, G4/G6 Evidence, Checklist Tắt Nút & Giải thích 2/5)

## 1. Thông tin Task & Điều kiện tiên quyết
- **Mã task:** `TV5-D29`
- **Phân hệ:** Raft Election + Recovery (`TV5`)
- **Mục tiêu:**
  1. Vẽ ví dụ minh họa chuyển nhiệm kỳ `term 4 → 5`, bầu cử đa số (`majority vote 3/5`), và kịch bản `leader crash` + phục hồi.
  2. Liên kết đầy đủ các bằng chứng log và screenshot thực tế từ các mốc kiểm thử `G4`–`G6` trong repository (phân tách rạch ròi `REAL_5_NODE_DOCKER/TCP/PG`, `FAKE/TRACE`, và `NOT_RUN/BLOCKED_ENV`).
  3. Viết checklist thao tác demo tắt nút (`4/5`, `3/5`, `2/5`, khởi động lại & catch-up) dùng đúng script và runbook của dự án.
  4. Chuẩn hóa phần giải thích kỹ thuật để người trình bày nêu **đúng và đầy đủ vì sao cụm 2/5 không bán vé**.
- **Điều kiện tiên quyết (`Test D27–D28 đã pass`):** **ĐẠT** — đã kiểm chứng chạy lại toàn bộ bộ test D27 (`ElectionSafetyReviewTest` 10/10), D28 (`ElectionFreezeTest` 4/4), toàn bộ gói `vn.nhom6.railway.raft.election.*Test`, live 5-node TCP consensus, integration harnesses, `shared`, và `scripts/test-election-lan.py` trên commit `de781bb` (chi tiết trong [`TV5-D29-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D29/TV5-D29-result.log)).
- **Trạng thái mã nguồn lõi:** [`RaftElectionService.java`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/backend-node/src/main/java/vn/nhom6/railway/raft/election/RaftElectionService.java) giữ nguyên bản đã đóng băng ở `TV5-D28` (`CLUSTER_SIZE = 5`, `REQUIRED_VOTES = 3`, `RuntimeMode.PRODUCTION`, `TimeoutConfig`, `WriteAvailabilityPolicy`, `StopLeaderAction`, `TermLogEntry`).
- **Tài liệu đối chiếu:** `docs/specs/00-MASTER.md` (§3), `docs/specs/04-RAFT.md` (§2–§10), `docs/specs/07-TESTING.md`, `docs/specs/08-DEPLOYMENT.md` (§2, §5–§9), `docs/implementation/TV5-D27-notes.md`, `docs/implementation/TV5-D28-notes.md`.

---

## 2. Ví dụ minh họa: Term 4 → 5, Majority Vote (3/5) & Leader Crash

### 2.1. Tham số cụm & quy ước trong code thật (`RaftElectionService.java`)
- **Tập voter cố định:** `VOTERS = ["node-1", "node-2", "node-3", "node-4", "node-5"]` (`CLUSTER_SIZE = 5`). Laptop 6 (`Monitor` + `Client`) là **non-voter**, không tính vào phiếu bầu hay quorum.
- **Ngưỡng đa số (Strict Majority):** `REQUIRED_VOTES = CLUSTER_SIZE / 2 + 1 = 3` (tối thiểu **3/5**).
- **Cấu hình thời gian LAN production (`TimeoutConfig.lanProductionDefaults()`):**
  - `heartbeatIntervalMillis = 150 ms`
  - `electionTimeout = 500 .. 1000 ms` (ngẫu nhiên khác nhau giữa các Node để hạn chế split vote)
  - `rpcTimeout = 500 ms`
  - `quorumFreshnessWindow = 1500 ms`

### 2.2. Sơ đồ tuần tự: Leader Crash ở Term 4 → Bầu lại Majority 3/5 ở Term 5 → Old Leader Rejoin

```mermaid
sequenceDiagram
    autonumber
    participant C as JavaFX Client (Laptop 6)
    participant N1 as node-1 (Follower->Candidate->Leader)
    participant N2 as node-2 (Follower)
    participant N3 as node-3 (Old Leader @ Term 4)
    participant N4 as node-4 (Follower)
    participant N5 as node-5 (Follower / Chậm nhịp)

    Note over N1,N5: Pha 1 — Cụm ổn định ở Term 4 (5/5 online, Leader = node-3, commitIndex = 12)
    N3->>N1: APPEND_ENTRIES heartbeat (term=4, leaderCommit=12)
    N3->>N2: APPEND_ENTRIES heartbeat (term=4, leaderCommit=12)
    N3->>N4: APPEND_ENTRIES heartbeat (term=4, leaderCommit=12)
    N3->>N5: APPEND_ENTRIES heartbeat (term=4, leaderCommit=12)

    Note over N3: Pha 2 — LEADER CRASH: tắt node-3 (stop-node / docker stop)
    N3--xN1: Mất heartbeat (> 500..1000ms)

    Note over N1: Pha 3 — Election Timeout hết hạn trên node-1 trước (~540ms)<br/>1) Tăng currentTerm: 4 -> 5<br/>2) Persist (term=5, votedFor=node-1) vào raft_meta<br/>3) Self-vote = 1/5 [EVENT_ELECTION_STARTED]
    N1->>N2: REQUEST_VOTE(term=5, candidate=node-1, lastIdx=12, lastTerm=4)
    N1->>N4: REQUEST_VOTE(term=5, candidate=node-1, lastIdx=12, lastTerm=4)
    N1->>N5: REQUEST_VOTE(term=5, candidate=node-1, lastIdx=12, lastTerm=4)
    N1--xN3: Timeout / ConnectionRefused (node-3 đang OFFLINE)

    Note over N2: Kiểm tra term=5>=4, chưa vote term 5, log up-to-date<br/>Persist (term=5, votedFor=node-1) TRƯỚC khi trả lời
    N2-->>N1: REQUEST_VOTE_RESPONSE(term=5, voteGranted=true) [Phiếu 2/5]

    Note over N4: Kiểm tra tương tự -> Persist (term=5, votedFor=node-1)
    N4-->>N1: REQUEST_VOTE_RESPONSE(term=5, voteGranted=true) [Phiếu 3/5 -> ĐẠT MAJORITY!]

    Note over N1: Đủ 3/5 phiếu (node-1 + node-2 + node-4) -> promoteToLeader()<br/>[EVENT_LEADER_ELECTED term=5] & append NO_OP (index=13, term=5)
    N1->>N2: APPEND_ENTRIES(term=5, leader=node-1, prevIdx=12, NO_OP)
    N1->>N4: APPEND_ENTRIES(term=5, leader=node-1, prevIdx=12, NO_OP)
    N1->>N5: APPEND_ENTRIES(term=5, leader=node-1, prevIdx=12, NO_OP)

    Note over N5: Nếu N5 nhận muộn REQUEST_VOTE từ ứng viên khác ở term=5 -> TỪ CHỐI (đã/sẽ theo term=5)<br/>Bất biến Vote Once Per Term: mỗi Node chỉ cấp tối đa 1 phiếu / 1 term

    C->>N1: BOOK_TICKET(seat=G03, requestId=uuid-...)
    N1->>N2: APPEND_ENTRIES(term=5, idx=14, BOOK G03)
    N1->>N4: APPEND_ENTRIES(term=5, idx=14, BOOK G03)
    N2-->>N1: APPEND_ENTRIES_RESPONSE(success=true, matchIndex=14)
    N4-->>N1: APPEND_ENTRIES_RESPONSE(success=true, matchIndex=14)
    Note over N1: 3/5 matchIndex>=14 & entry term==currentTerm(5) -> commitIndex=14, apply DB -> CONFIRMED
    N1-->>C: BOOK_TICKET_RESPONSE(CONFIRMED)

    Note over N3: Pha 4 — node-3 khởi động lại (restart-node / docker start)<br/>DbStateLoader(RESTART): nạp term=4, votedFor=node-3, commitIndex=lastApplied=12
    N1->>N3: APPEND_ENTRIES(term=5, leader=node-1, prevIdx=12, ...)
    Note over N3: Phát hiện term 5 > 4 -> observeHigherTerm(5)<br/>Persist (term=5, votedFor=null) -> STEP DOWN FOLLOWER<br/>LeadershipGuard hủy mọi callback term 4 cũ<br/>Catch-up log index 13..14 và apply vào PG3
    N3-->>N1: APPEND_ENTRIES_RESPONSE(term=5, success=true, matchIndex=14)
```

### 2.3. Sơ đồ trạng thái & quy tắc chuyển tiếp để trình bày nhanh trên slide

```text
  [Term 4: 5/5]                                 [Leader Crash -> 4/5]
  node-3 = LEADER (term=4, commit=12)   ──▶    node-3 OFFLINE (không xóa volume PG3)
  node-1,2,4,5 = FOLLOWER                      Heartbeat ngừng > 500..1000ms
                                                       │
                                                       ▼
  [Term 5: Majority Vote 3/5]                   [Node-1 Election Timeout]
  • node-1: self-vote        (1/5)              • term: 4 -> 5 (persist raft_meta)
  • node-2: voteGranted=true (2/5)  ◀──────     • votedFor = node-1 (persist trước RPC)
  • node-4: voteGranted=true (3/5)              • role: FOLLOWER -> CANDIDATE
  => Đạt REQUIRED_VOTES = 3/5!                  • gửi REQUEST_VOTE(term=5, lastLog=12@t4)
                                                       │
         ┌─────────────────────────────────────────────┴──────────────────────────────────────┐
         ▼                                                                                    ▼
  [Thắng cử ở Term 5]                                                           [Nhánh phụ: Split Vote / Stale Log]
  • node-1 lên LEADER (term=5)                                                  • Nếu chia phiếu (vd 2-2) -> không ai đạt 3/5
  • node-5 (nếu có đối thủ ở term 5) không thể đảo kết quả:                     • ElectionRetryCoordinator hết hạn -> term 5 -> 6
    mỗi voter chỉ vote 1 lần/term                                               • Nếu log candidate cũ hơn -> bị từ chối vote
  • node-3 bật lại: thấy term 5 > 4 -> step down FOLLOWER, catch-up 13..14        (TC-RAFT-02: kiểm tra lastLogTerm rồi lastLogIndex)
```

> **Ghi chú đối chiếu fixture trong repo:** Các luồng chuyển term và failover thực thi trong mã nguồn có thể xem trực tiếp ở [`recorded-trace-leader-failover-4of5.json`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/backend-node/src/test/resources/fixtures/lan-failover/recorded-trace-leader-failover-4of5.json) (`node-3` dừng ở term 5 → `node-1` thắng 4/5 ở term 6 → `node-3` rejoin), [`recorded-trace-partition-3-2-heal.json`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/backend-node/src/test/resources/fixtures/lan-failover/recorded-trace-partition-3-2-heal.json) (`term 3 → 4`), và [`recorded-trace-3of5-and-2of5-quorum-loss.json`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/backend-node/src/test/resources/fixtures/lan-failover/recorded-trace-3of5-and-2of5-quorum-loss.json) (`term 4 → 5` khi chỉ còn 2/5 và 0 Leader).

---

## 3. Trọng tâm thuyết minh: Vì sao cụm còn 2/5 KHÔNG bán vé?

Đây là tiêu chí nghiệm thu cốt lõi của `TV5-D29` (**"Người trình bày nêu đúng vì sao 2/5 không bán vé"**). Người trình bày cần nêu đủ **3 ý sau** (từ lý thuyết Raft đến cơ chế chặn trong code của Nhóm 6):

1. **Nguyên tắc đa số (Quorum Intersection) — Tránh Split-Brain & Double-Booking:**
   - Cụm có cố định `CLUSTER_SIZE = 5` voter (`node-1..node-5`). Đa số tuyệt đối là $\lfloor 5/2 \rfloor + 1 = 3$ (`REQUIRED_VOTES = 3`).
   - Lý do phải là `3/5`: hai tập bất kỳ có kích thước $\ge 3$ trong 5 nút **luôn giao nhau ở ít nhất $3 + 3 - 5 = 1$ nút chung**. Nút giao này bảo đảm mọi Leader được bầu hợp lệ ở term mới đều có thông tin về các vé đã commit trước đó.
   - Ngược lại, nếu cho phép **2/5** bán vé, thì khi mạng bị chia đôi thành **nhóm 2 nút** và **nhóm 3 nút**, nhóm 3 nút (đạt đa số) bầu Leader mới và bán ghế `G05` cho khách A, đồng thời nhóm 2 nút cũng bán đúng ghế `G05` cho khách B → **bán trùng vé (Double-Booking)**, vi phạm bất biến `SPEC-00 §3.2` (tối đa 1 vé `ACTIVE` cho mỗi `(SE-001, seatId)`).
2. **Điều gì xảy ra cụ thể khi cụm chỉ còn 2/5 trong hệ thống Nhóm 6?**
   - **Trường hợp A — Cụm chưa có Leader (ví dụ Leader chết và mất thêm 2 nút):** Candidate trong nhóm 2/5 chỉ thu được tối đa **2 phiếu** (chính nó + 1 peer `< 3`). Không nút nào thắng cử được → có **0 Leader** → mọi lệnh `BOOK_TICKET` bị từ chối (`NOT_LEADER`, `leaderHint = null`), dù `currentTerm` có thể tiếp tục tăng (`4 → 5 → ...`) qua các vòng retry.
   - **Trường hợp B — Leader cũ còn giữ `Role.LEADER` trong RAM (bị cô lập hoặc 3 Follower vừa tắt):** Leader cũ nhận tối đa **2 ACK** (chính nó + 1 Follower = `2/5 < 3`). Khi gọi `RaftElectionService.checkWriteAvailability(now)` → `WriteAvailabilityPolicy` đánh giá `activeVoters = 2 < quorumSize = 3` và trả `AvailabilityStatus.NO_QUORUM`; `CommitAdvancer` không bao giờ tăng `commitIndex`, nên State Machine (`PostgreSQL`) không apply vé và Client **không bao giờ nhận `CONFIRMED`** (nhận `NO_QUORUM` hoặc `TIMEOUT_UNKNOWN` nếu gói tin mất/trễ bất định).
3. **Điểm phân biệt dễ bị giảng viên hỏi xoáy:**
   - **Ping được 1 peer (`2/5`) ≠ có quorum:** `WriteAvailabilityPolicy` tách bạch `recordPeerPing` (chỉ kiểm tra sống/TCP) khỏi `recordPeerAck` (ACK lưu log bền vững kèm `currentTerm` trong `quorumFreshnessWindow = 1500ms`). Có kết nối tới 1 peer vẫn chỉ là 2/5 → từ chối ghi.
   - **Không rollback bừa entry chưa commit khi timeout (`uncommittedEntryRetained = true`):** Leader 2/5 không tự xóa entry chưa commit trong log cục bộ hay đổi thành `REJECTED`; nếu mạng nối lại và Leader đa số ở term cao hơn đã thắng cử, entry mồ côi chưa commit ở nhánh 2/5 sẽ bị ghi đè sạch qua Raft Log Matching (`AppendEntries`).
   - **Laptop 6 (Monitor + Client) tắt hoặc sống không làm đổi 2/5 thành 3/5:** Monitor là non-voter (`TC-DEPLOY-02`), chỉ quan sát `NODE_STATUS`, tuyệt đối không bỏ phiếu hay đếm vào quorum.

---

## 4. Liên kết Log & Screenshot kiểm chứng G4 / G5 / G6 (Trung thực theo `AGENTS.md §6`)

### 4.1. Bằng chứng Log & DB thực tế (G4/G5 Docker 5-Node TCP + PostgreSQL & Regression D27–D28)

| Mốc / Phạm vi | Nội dung kiểm chứng | Đường dẫn bằng chứng thật trong repo | Trạng thái / Mức chứng cứ |
|---|---|---|---|
| **G4/D15 — 5-Node Docker Election + PG** | 5/5 bầu cử, 3/5 bầu lại khi Leader tắt, 2/5 không có Leader mới, 3/5→5/5 hồi phục, higher-term `127→128` lưu bền trong PG | [`RESULT.txt`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D15/docker/RESULT.txt), [`status-samples.json`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D15/docker/status-samples.json), [`node-2.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D15/docker/node-2.log), [`node-5.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D15/docker/node-5.log), [`higher-term-postgresql.txt`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D15/docker/higher-term-postgresql.txt), [`TV5-D15-docker-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D15/TV5-D15-docker-result.log) | **PASS** (`REAL_DOCKER_5_NODE_ELECTION`, election only) |
| **G5 — Leadership Guard & Restart** | 5 container backend + 5 PG riêng (`DbStateLoader GENESIS/RESTART`), mất Leader, không double-leader | [`RESULT.txt`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/G5/leadership-guard/RESULT.txt), [`node-1.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/G5/leadership-guard/node-1.log), [`status-samples.json`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/G5/leadership-guard/status-samples.json), [`G5-ACCEPTANCE-REPORT.md`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/docs/reviews/G5-ACCEPTANCE-REPORT.md) | **PASS** (theo biên bản G5 & Docker run D16) |
| **D24 — Restart 5 Docker + PG 16** | Tắt/bật Follower & Leader thật qua TCP v1, `REQUEST_VOTE` single-vote-per-term, giữ nguyên 15 `raft_log` trên 5 DB, `ElectionRestartTest` 18/18 | [`TV5-D24-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D24/TV5-D24-result.log), [`TV5-D24-notes.md`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/docs/implementation/TV5-D24-notes.md) | **PASS** (`REAL_DOCKER_5_NODE + PG16`) |
| **D27 — Election Safety Review** | Rà 6 safety property (`PROP-01..06`), sửa `P0-1..5`, `P1-1..3`, log rõ `[SAFETY-PROPERTY][PROP-XX]` | [`TV5-D27-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D27/TV5-D27-result.log), [`TV5-D27-notes.md`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/docs/implementation/TV5-D27-notes.md) | **PASS** (`10/10` Safety Review; `345` Election tests) |
| **D28 — Code Freeze & Re-run G4–G6** | `RuntimeMode.PRODUCTION`, hoàn thiện 16 `EVENT_*`, `TimeoutConfig`, `FiveNodeTcpConsensusIntegrationTest`, `801/801` Raft tests với PG 16 thật; `compare-5db.ps1` | [`TV5-D28-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D28/TV5-D28-result.log), [`TV4-D28-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D28/TV4-D28-result.log), [`TV2-D28-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D28/TV2-D28-result.log), [`TV3-D28-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D28/TV3-D28-result.log) | **PASS** (`REAL_TCP_5_NODE + LOCAL_PG16`; physical 6-laptop **NOT_RUN**) |
| **G6 — Failover LAN Runner & Replay** | `scripts/test-election-lan.py` (`--mode fake`, 3 `--mode replay`, `--mode live` chặn placeholder exit 2); `scripts/g6-lan-fault.ps1` (`SelfTest` 13 ca, `DryRun`); `PartitionHarness` (5-node loopback TCP) | [`TV5-D25-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D25/TV5-D25-result.log), [`TV6-D26-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D26/TV6-D26-result.log), [`TV6-D22-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D22/TV6-D22-result.log), [`TV6-D24-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D24/TV6-D24-result.log) | **PASS trên Fake/Trace/Loopback**; **6 laptop LAN vật lý = `NOT_RUN`** |

### 4.2. Liên kết Screenshot UI phục vụ trình chiếu (Kèm nhãn trung thực nguồn dữ liệu)

> **Lưu ý trung thực (`SPEC-07 §1` & `AGENTS.md §6`):** Các ảnh UI JavaFX dưới đây được chụp từ `desktop-client` trên luồng **FAKE / RECORDED-TRACE** (TV1 đã gắn nhãn rõ trong từng ảnh và log `TV1-D19..D28-result.log`), dùng để minh họa hành vi giao diện tương ứng khi thuyết minh; **không** thay thế ảnh chụp live trên cụm 6 laptop vật lý tại buổi demo/G6 thật.

| Tình huống minh họa khi thuyết minh | Ảnh Screenshot | Log đối chiếu đi kèm |
|---|---|---|
| **Mất quorum `2/5` (`NO_QUORUM` — không bán vé)** | [`TV1-D19-no-quorum.png`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D19/TV1-D19-no-quorum.png) | [`TV1-D19-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D19/TV1-D19-result.log) |
| **Timeout / mất response sau khi gửi (`TIMEOUT_UNKNOWN` + tra cứu `requestId`)** | [`TV1-D19-unknown-lookup.png`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D19/TV1-D19-unknown-lookup.png), [`TV1-D27-ui-unknown-pending.png`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D27/TV1-D27-ui-unknown-pending.png) | [`TV1-D19-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D19/TV1-D19-result.log), [`TV1-D27-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D27/TV1-D27-result.log) |
| **Lỗi trước khi gửi (`FAILED_NOT_SENT`) & Ghế đã bán (`SEAT_ALREADY_BOOKED`)** | [`TV1-D19-network-not-sent.png`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D19/TV1-D19-network-not-sent.png), [`TV1-D19-rejected-seat.png`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D19/TV1-D19-rejected-seat.png) | [`TV1-D19-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D19/TV1-D19-result.log) |
| **Reconnect khi Leader lỗi & bảo toàn Pending Request** | [`TV1-D21-ui.png`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D21/TV1-D21-ui.png) | [`TV1-D21-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D21/TV1-D21-result.log) |
| **Kịch bản lỗi LAN phát lại từ Trace (`G6` UI Harness)** | [`TV1-D26-ui.png`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D26/TV1-D26-ui.png) | [`TV1-D26-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D26/TV1-D26-result.log), [`TV1-D26-ui-timeline.csv`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D26/TV1-D26-ui-timeline.csv) |
| **Giao diện bản đóng băng `RELEASE v1.0.0-rc1` (không còn Mock panel)** | [`TV1-D28-ui.png`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D28/TV1-D28-ui.png) | [`TV1-D28-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D28/TV1-D28-result.log) |

**Khoảng trống cần bổ sung khi chạy Demo / G6 thật trên 6 laptop:** Chụp ảnh màn hình thật của **Cluster Monitor** (Laptop 6) ở các mốc `5/5`, `4/5` (sau khi tắt Leader động), `2/5` (`NO_QUORUM` — 0 bán vé), `5/5` (`CATCH_UP_COMPLETE` → `SYNCED`) và lưu kèm log 5 node vào thư mục bằng chứng thực địa (theo `docs/specs/07-TESTING.md §6`).

---

## 5. Checklist Demo Tắt Nút (Leader Crash, 3/5, 2/5 & Phục hồi Catch-up)

> **Quy tắc bắt buộc (`SPEC-08 §5, §6`):**
> - **KHÔNG** hardcode `node-1` là Leader; luôn dò Leader động qua `NODE_STATUS` (`scripts/select-leader.ps1`).
> - **KHÔNG** tắt nút giả trên giao diện Monitor; phải dừng tiến trình/container thực (`scripts/stop-node.ps1` / `docker stop`).
> - **KHÔNG** chạy `docker compose down -v` trên từng máy lẻ khi đang demo (làm mất `raft_meta` / `raft_log` bền vững).

### Bước 0 — Kiểm tra trước giờ trình diễn (Pre-flight)
- [ ] **Đủ 6 máy / 5 voter:** Laptop 1–5 mỗi máy chạy 1 Backend Node (`:9100` client, `:9200` peer) + 1 PostgreSQL volume riêng; Laptop 6 mở Cluster Monitor + JavaFX Client.
- [ ] **Dữ liệu sạch & đồng bộ:** Cả 5 Node có đúng `SE-001` với 10 ghế `G01`–`G10` `AVAILABLE`, `lastApplied = commitIndex`. Kiểm tra bằng `database/compare-5db.ps1` → `CONCLUSION: CONSISTENT (exit=0)`.
- [ ] **Xác định Leader động ban đầu:**
  ```powershell
  # Chế độ dev Docker 1 máy:
  .\scripts\select-leader.ps1 -AsJson
  # Chế độ LAN 6 laptop (truyền đúng IP thực của Laptop 1..5):
  .\scripts\select-leader.ps1 -Endpoints "node-1@<IP1>:9100,node-2@<IP2>:9100,node-3@<IP3>:9100,node-4@<IP4>:9100,node-5@<IP5>:9100" -AsJson
  ```
- [ ] Ghi nhớ cặp `(Leader hiện tại, currentTerm)` — ví dụ `node-3 @ term = 4` — để đọc to trước khi tắt nút.

### Bước 1 — Tắt đúng Node đang là Leader (`5/5 → 4/5`, `TC-AC07`)
- [ ] **Thao tác tắt nút:**
  ```powershell
  # Dev Docker:
  .\scripts\stop-node.ps1 -TargetLeader -UseCompose -ComposeFile docker/compose.dev.yml -Project docker
  # Hoặc trên đúng laptop đang giữ Leader (LAN):
  docker stop -t 10 railway-backend-<leaderId>
  ```
- [ ] **Kiểm tra trạng thái ngay sau khi tắt (`~1–2s`):**
  - [ ] Node Leader cũ chuyển `OFFLINE` trên Cluster Monitor (Laptop 6).
  - [ ] Sau `electionTimeout` (`500..1000 ms`), một trong 4 Node còn lại tự tăng `term` (`4 → 5`), đạt tối thiểu **3/5 phiếu** và lên `LEADER` mới.
  - [ ] Ghi nhận đúng 1 `LEADER` duy nhất ở `term = 5` bằng `.\scripts\select-leader.ps1`.
- [ ] **Kiểm chứng nghiệp vụ trên 4/5:** Đặt thử 1 ghế trống (ví dụ `G03`) từ JavaFX Client → nhận `CONFIRMED` (`commitIndex` & `lastApplied` tăng trên 4 Node sống).
- [ ] **Câu chốt của người trình bày:** *"Khi Leader ở term 4 gặp sự cố, 4 nút còn lại hết timeout, bầu Leader mới ở term 5 với tối thiểu 3/5 phiếu và tiếp tục bán vé bình thường."*

### Bước 2 — Tắt thêm Node để kiểm chứng `3/5` (`TC-AC05B`) và ngưỡng mất quorum `2/5` (`TC-AC06`)
- [ ] **Tắt thêm 1 Follower (còn `3/5`):**
  ```powershell
  .\scripts\stop-node.ps1 -NodeId <followerId> -UseCompose -ComposeFile docker/compose.dev.yml -Project docker
  ```
  - [ ] Nếu cần bán thử 1 ghế (ví dụ `G04`): cụm vẫn đạt `3/5` → giao dịch vẫn `CONFIRMED`.
- [ ] **Tắt thêm 1 Node nữa (còn `2/5`):**
  - [ ] Xác nhận trên Monitor chỉ còn đúng **2 Node `ONLINE`** và **3 Node `OFFLINE`**.
  - [ ] Gửi một lệnh đặt vé **mới hoàn toàn** (ghế trống `G06`, `requestId` mới) từ JavaFX Client.
  - [ ] **Kiểm chứng bắt buộc:**
    - [ ] Client **KHÔNG BAO GIỜ** nhận `CONFIRMED` (nhận `NO_QUORUM`, `NOT_LEADER`, hoặc `TIMEOUT_UNKNOWN`).
    - [ ] Ghế `G06` **KHÔNG** chuyển `BOOKED` trong PostgreSQL của 2 Node đang sống (`tickets` không tăng dòng `ACTIVE`, `commitIndex` đứng yên).
- [ ] **Câu chốt của người trình bày:** *"Cụm 5 voter cần tối thiểu 3 phiếu đa số. Khi chỉ còn 2/5, hệ thống chủ động dừng xác nhận vé mới (`NO_QUORUM`) để bảo toàn an toàn, tránh trường hợp 2 nhóm bị chia cắt mạng cùng bán trùng một ghế."*

### Bước 3 — Bật lại các Node đã tắt (`2/5 → 3/5 → 5/5`, `TC-AC08`) & Kiểm tra Catch-up
- [ ] **Khởi động lại các Node đã tắt (không xóa volume):**
  ```powershell
  # Dev Docker:
  .\scripts\restart-node.ps1 -NodeId <nodeId> -UseCompose -ComposeFile docker/compose.dev.yml -Project docker -WaitStatus
  # Hoặc trên laptop LAN tương ứng:
  docker start railway-backend-<nodeId>
  ```
- [ ] **Kiểm tra phục hồi từng lớp:**
  - [ ] **Quorum hồi phục tại `3/5`:** Ngay khi Node thứ 3 bật lại, cụm bầu lại/duy trì được Leader ở term cao hơn (`term >= 5`) và bán vé mới bình thường.
  - [ ] **Old Leader step-down & giữ log bền vững:** Kiểm tra log Node Leader cũ khi bật lại có `DbStateLoader ... bootstrapType=RESTART` (không về term 0) và hạ vai trò xuống `FOLLOWER` khi nhận `term` mới từ Leader hiện tại.
  - [ ] **Catch-up hoàn tất tại `5/5`:** Trên Monitor, cả 5 Node cùng đạt `ONLINE`, cùng `term`, cùng `commitIndex == lastApplied`, trạng thái đồng bộ chuyển `SYNCED`.
  - [ ] **Đối chiếu 5 PostgreSQL độc lập:** Chạy `database/compare-5db.ps1` → `CONCLUSION: CONSISTENT (exit=0)`, `Tickets` và `state_hash` khớp nhau 100% trên cả 5 DB, không có ghế nào có > 1 vé `ACTIVE`.

### Bước 4 — Bẫy cần tránh khi demo trực tiếp
- [ ] Nếu có lệnh đang `TIMEOUT_UNKNOWN` lúc vừa tắt Leader: dùng đúng nút **"Tra cứu kết quả" (`GET_REQUEST_RESULT`)** hoặc **"Gửi lại" với cùng `requestId`** trên Client; **không** bấm tạo đơn mới để tránh hiểu nhầm.
- [ ] Sau khi nhấn `stop-node`, chờ qua hết cửa sổ `electionTimeout` (`~1–2 giây`) trước khi bấm đặt vé kiểm tra failover nếu muốn thấy `CONFIRMED` ngay thay vì chờ Client tự redirect/retry.
- [ ] Không bao giờ bật lại mạng/Node bằng cách xóa database cục bộ của riêng 1 máy đang chạy (đã chứng minh lỗi `LAG_UNRESOLVED exit=3` ở `TV2-D28-result.log`).

---

## 6. Tóm tắt kết quả chạy lại kiểm thử D27–D28 tại phiên D29

Chi tiết đầy đủ nằm tại [`TV5-D29-result.log`](file:///home/nguyenhuu/Hoc%20Tap/HTPT/railway-distributed-system/artifacts/evidence/D29/TV5-D29-result.log) (chạy trên commit `de781bb0cfa43a2d325a1b60d8fc97df8f5d7fe6`):
- **D27–D28 Targeted & Election Suites:** `101 run, 0 failures, 0 errors, 4 skipped` (**PASS**, `7.685 s`; 4 skip là JDBC PostgreSQL tùy chọn khi chưa set `RAILWAY_TEST_JDBC_URL`).
- **Full `vn.nhom6.railway.raft.election.*Test`:** `349 run, 0 failures, 0 errors, 5 skipped` (**PASS**, `5.703 s`).
- **Live 5-Node TCP Consensus & LAN Preflight (`FiveNodeTcpConsensusIntegrationTest`, `LanConfigPreflightTest`, `LanLivePreflightAndIsolationTest`):** `12 run, 0 failures, 0 errors, 0 skipped` (**PASS**, `3.881 s`).
- **Integration Harnesses (`PartitionHarness`, `ConcurrentBookingRunner`, `ReadBarrierAndRetryTest`, `ClusterSmokeTest`, `AcceptanceSuiteTest`):** `46 run, 0 failures, 0 errors, 3 skipped` (**PASS**, `8.691 s`; 3 skip là opt-in Docker/Windows local inventory).
- **Shared Protocol Contract (`mvn -B -ntp -pl shared test`):** `39 run, 0 failures, 0 errors, 0 skipped` (**PASS**, `1.118 s`).
- **LAN Failover Python Runner (`scripts/test-election-lan.py`):** `--mode fake` (**PASS** exit `0`), 3 `--mode replay` fixtures (**PASS** exit `0`), `--mode live` với placeholder IP (**BLOCKED fail-closed** exit `2`).
- **Giới hạn môi trường phiên D29:** Docker daemon và PostgreSQL container không khả dụng trong sandbox Linux hiện tại và không có 6 laptop LAN vật lý, nên các ca `PostgreSQL JDBC` (`5`), `ClusterSmokeTest` Docker Compose (`2`), `AcceptanceSuiteTest` local Windows (`1`), và **G6 6-laptop vật lý** được ghi nhận trung thực là `SKIPPED` / `NOT_RUN`.
