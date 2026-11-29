# TV6-D30 — Final demo preparation report

Ngày: **30/11/2026, Asia/Saigon**. Owner: **TV6 Trần Hoàng Đạt**.
Timestamp raw dùng UTC, có thể mang ngày 29/11. Branch `dat`.

**Nghiệm thu đầu ra chuẩn bị TV6-D30: ĐẠT phần checklist + rehearsal/collector fixture có log.**
**Nghiệm thu G8 live/demo: KHÔNG ĐẠT / NOT_RUN.** Không chạy booking/fault/SQL thật trên cụm
5 Node hoặc demo LAN trong lượt này; không tạo release tag hay push/merge tự động.

## 1. Baseline và phạm vi

- Source/tooling D29: `b9fc53f83cdd4ccad41fa820795b955d48598055`.
- Production candidate của gói D29: `2ddc0b533932cad357ef97a7c296b95a9388ea9f`.
- ZIP local: `dist/railway-offline-d28-v2.zip`, SHA256
  `2ccb1574d1833323d2b74a03f6cef02437b0f09e020333e9496dcec282899bb1`.
- Đây là candidate/package chuẩn bị, **không phải release G7 đã duyệt**; `offlineComplete=false`.
- Chỉ thêm `docs/implementation/final-demo-checklist.md` và báo cáo này. Collector/rehearsal
  nằm trong code block `G8-TOOLS` của checklist, được trích ra chạy trực tiếp; không thêm script thứ ba.
- SPEC-01 AC02/03/06/07/08, SPEC-03, SPEC-07/08; giữ nguyên TCP DTO, Raft, migration/schema.
  Cả chuỗi demo không thay toàn bộ AC01–AC10 hoặc chứng minh mất máy vật lý.

## 2. Kiểm thử đã thực sự chạy

Môi trường: Windows PowerShell 5.1, Maven 3.9.11, JDK sẵn có 25.0.4.1; Java source target 21
theo POM. Không suy build toolchain thành xác nhận JavaFX runtime offline. Docker CLI có sẵn
nhưng Linux Engine không hoạt động trong lần collector D30 này.

| ID | Command / thao tác đã chạy | Actual | Kết luận đúng phạm vi |
|---|---|---|---|
| D30-T01 | `scripts/g5-acceptance.ps1 -Mode DryRun -MavenPath <Maven3.9.11> -OutputDirectory <TEMP>/railway-tv6-d30/g5-dryrun -ResultLog <TEMP>/railway-tv6-d30/g5-dryrun.log` | Actual process exit **0**; ConcurrentBookingRunner **8** + ReadBarrierAndRetryTest **14** = **22 tests**, failures/errors/skipped **0** | **ĐẠT fixture**. TCP thật tới server giả loopback, fault/SQL/log collector giả; không có Raft/PG thật |
| D30-T02 | `scripts/g6-lan-fault.ps1 -Mode DryRun -OutputDirectory <TEMP>/railway-tv6-d30/g6-dryrun -ResultLog <TEMP>/railway-tv6-d30/g6-dryrun.log` | Actual process exit **0**; 5 Compose configs kiểm được, fake kill/restart/partition/heal/log kết thúc đúng | **ĐẠT runner rehearsal**, không remote/TCP/firewall mutation và không G6/G8 thật |
| D30-T03 | Trích đúng `G8-TOOLS`, gọi `Invoke-G8Rehearsal ... -InjectFailure None` | Function return **0**, outer PowerShell exit **0**; đủ sáu phase, G02 → G05 → Leader → 2/5 → recovery | **ĐẠT rehearsal**. G02/fault/recovery là model; G05 đính kèm kết quả TCP fixture riêng, không giả là một phiên Raft |
| D30-T04 | `-InjectFailure BadConcurrency` | Function return **1**, lỗi `Missing six distinct fixture requestIds`, vẫn thu recovery fixture | **ĐẠT negative control**: không báo PASS khi dữ liệu concurrency thiếu |
| D30-T05 | `-InjectFailure NoRecovery` | Function return **1**, `FAIL recovery: INJECTED recovery failure` | **ĐẠT negative control**: không nuốt lỗi recovery |
| D30-T06 | Chạy lại vào Root evidence đã có | Từ chối `Rehearsal requires a fresh evidence root` trước khi ghi lại log | **ĐẠT bảo toàn evidence** |
| D30-T07 | Dùng `demo-reset-all.ps1 -Action Verify -ChecksumRoot <each-phase>` cho sáu phase | **6/6 process exit 0**, mỗi phase kiểm **8** file được hash | **ĐẠT integrity**, không chứng minh nội dung fixture là trạng thái cụm thật |
| D30-T08 | `collect-logs.ps1 -ComposeFile docker/compose.dev.yml -OutputDirectory <TEMP>/railway-tv6-d30/existing-cluster-readonly -LogPath <TEMP>/railway-tv6-d30/existing-cluster-readonly.log -Tail 120 -TimeoutMs 750` | Actual process exit **2**; Docker pipe unavailable, Node responses **0/5**, real logs **0/5** | **KHÔNG ĐẠT collector dữ liệu thật / BLOCKED**; không biến 0 mẫu thành safety PASS |
| D30-T09 | `Invoke-G8Collector -Mode Host ... -NodeId node-1 -Backend railway-backend-node-1 -Postgres railway-postgres-1 ...` | Function return **2**; hai logs/inspect/SQL thất bại vì Docker Engine; ghi đủ collector JSON, lỗi và raw outputs | **ĐẠT xử lý thiếu môi trường**, **KHÔNG ĐẠT thu được SQL/log thật**; Host success path chưa xác minh trên Node/PG đang chạy |
| D30-T10 | `demo-reset-all.ps1 -Action Verify -BundlePath dist/railway-offline-d28-v2` | Integrity **476 files PASS**, actual readiness process exit **2** | **KHÔNG ĐẠT final offline package**: thiếu Client ZIP và Monitor runtime/launcher/lib |

JAVA_HOME thực dùng: `C:\Users\dattr\.vscode\extensions\redhat.java-1.58.0-win32-x64\jre\25.0.4.1-win32-x86_64`.
MavenPath: `%TEMP%\railway-monitor-tools\apache-maven-3.9.11\bin\mvn.cmd`.
G5 DryRun đã chạy Maven với `-pl integration-tests -am`, chỉ chọn
`ConcurrentBookingRunner,ReadBarrierAndRetryTest`, `-Dsurefire.failIfNoSpecifiedTests=false`,
`-Dcluster.smoke=false -Dcluster.g4.leader=false test`. Không chạy Live hoặc viết SQL thật.

## 3. Kết quả chuỗi dry-run và trạng thái G8 thật

| Case | Input / expected dry-run | Actual rehearsal | G8 thật |
|---|---|---|---|
| G8-00 | Synthetic baseline 5 voter; fixture Leader node-3 | Snapshot `00-baseline`, fake term 8 / logical commit 10 | **KHÔNG ĐẠT / NOT_RUN** — chưa có phiên release 5 Node đo được |
| G8-01 / AC02 | BOOK G02, 1 ID mới, expected một fixture effect | G02 model=1, fake logical commit 11; **không gửi G02 qua TCP/DB** | **KHÔNG ĐẠT / NOT_RUN** — chưa có CONFIRMED + commit/apply/SQL thật |
| G8-02 / AC03 | G05 loopback fixture, 6 IDs / một thành công / năm từ chối | 6 IDs khác nhau; 1 CONFIRMED, 5 REJECTED `SEAT_ALREADY_BOOKED`; latency từng request có log | **KHÔNG ĐẠT / NOT_RUN** — server giả, chưa chứng minh 5 DB thật/Client release |
| G8-03 / AC07 | Fake kill Leader, model chuyển Leader | Node-3 → node-2, fake term 8→9; model còn 4/5 | **KHÔNG ĐẠT / NOT_RUN** — không dừng container, không đo election hay BOOK G06 thật |
| G8-04 / AC06 | Model chỉ còn 2/5; ID G07 sinh sau phase fault; không apply trong cửa sổ mất quorum | UNKNOWN/NO_QUORUM giả; logical commit giữ 12, G07=0 | **KHÔNG ĐẠT / NOT_RUN** — chưa có request/term/index/SQL thật trong cửa sổ mất quorum |
| G8-05 / AC08 | Fake recovery 5/5, giữ fixture effects | Model 5/5, G02/G05=1; 5 fixture log files/phase | **KHÔNG ĐẠT / NOT_RUN** — chưa xác minh volume giữ nguyên, catch-up hoặc hội tụ 5 PostgreSQL |
| G8-06 | Lookup request UNKNOWN sau recovery giữ cùng ID | Chỉ có hướng dẫn; **không chạy lookup thật** | **KHÔNG ĐẠT / NOT_RUN** — cần chạy khi cả nhóm tập trung |

Các chỉ số 8/9/10/11/12 trên chỉ là dữ liệu model tại bộ nhớ, **không phải term/commit của Node**.
Kết quả G05 đến từ fixture riêng đã chạy trước rehearsal; không gán fixture index vào model làm
bằng chứng commit. Model không tự chứng minh thuật toán Raft; chính code/test Raft cần nghiệm thu thật.

## 4. Blockers, owner và bàn giao

| Blocker chưa đạt | Lý do đã quan sát / bằng chứng còn thiếu | Owner / bước tiếp theo |
|---|---|---|
| D30-B01 collector thật | Docker Linux Engine pipe không tồn tại; năm Node timeout trong lần đọc; không thu được PG SQL thật | TV6/máy demo: khởi động đúng Docker, deploy candidate trên cụm dành riêng; chạy lại collector Host ở từng máy, giữ output lỗi cũ |
| D30-B02 Client offline | Chưa nhận ZIP/runtime Client D29 và source revision + SHA256 bàn giao; log của TV1 không thay file thật | TV1 → TV6: chuyển artifact thực, review tương thích backend, đóng gói/checksum lại |
| D30-B03 Monitor offline | Chưa có gói runtime Windows 21/launcher/lib đã thử mở; JAR build D29 không đủ để gọi offline launch PASS | TV6: hoàn thiện runtime/launcher, mở thật khi không Internet và lưu evidence |
| D30-B04 G8 live/LAN | Chưa có phiên cả nhóm trên đủ 5 voter + 5 PG, inventory/mesh/ảnh/SQL và thao tác fault thật theo lịch | Cả nhóm, TV6 điều phối; điền từng case theo checklist, không copy trạng thái fixture PASS |
| D30-B05 release gate | Gói D29 đánh dấu NOT_APPROVED_G7; hồ sơ approval và nghiệm thu release thật chưa được cung cấp cho lượt này | Trưởng nhóm/TV1–TV5: đối chiếu receipts/PR/release snapshot trước G8 |
| D30-B06 carried D28 | D27-P0-DOCKER-REJOIN-CATCHUP conditional AC05 và việc test ghi lại CSV tracked chưa được xác nhận đóng trong evidence D28/D29 | TV3/TV4 phối hợp TV2/TV5, TV1/TV6 cho test output: retest đúng điều kiện, ghi commit/PR và kết quả; không nói đã tái hiện lỗi ở D30 |

Đây là blockers/missing evidence của phiên chuẩn bị; **không tạo P0/P1 bug mới chỉ vì thiếu máy**.
Khi live quan sát lỗi thật: ghi requestId/phase/expected/actual, P0/P1, PR/owner; phân công theo
checklist, retest sau fix. Không tự gửi tin nhắn cho thành viên hoặc tự báo trưởng nhóm đã duyệt.

## 5. Evidence lưu trong báo cáo

Raw local root: `%TEMP%\railway-tv6-d30`. Phụ lục dưới đây giữ log chính và SHA256 để báo cáo
có bằng chứng ngay trong hai file được giao; không chỉ trỏ vào TEMP có thể mất khi dọn máy.
Fixture files được ghi rõ FAKE, Host collector giữ cả raw lỗi. Checksum chứng minh integrity,
không phải chữ ký/approval hoặc chứng nhận safety. Không có file password/.env/Config.Env.

<!-- D30-ACTUAL-EVIDENCE -->

### Dấu vết code và artifact

Checklist SHA256: c2bd57661203a2210de254a599ec3b609b8e4f7153e52eb6603627c959c77a56
G8-TOOLS extracted UTF-8 SHA256: 58de471eb4163044a675ac81ac4186d7aeea54006657191e8f85ef746d94ad0f
- scripts/g5-acceptance.ps1 SHA256=f7df0f5085d765a4aea53a5a32bfa8e2296c5f4a410493022ec82dbe2bba50f9
- scripts/g6-lan-fault.ps1 SHA256=603304a1baeaf91a810983ea9fca6dee45e2d6b6360f1b299a5a477eb44c9e0f
- scripts/collect-logs.ps1 SHA256=6451400173d9334395ced93b27fd3ee0b5bb47f21b7a11d860a636ee8eb62541
- scripts/demo-reset-all.ps1 SHA256=e60a9efe2acbb00801c7d54c41501136dd6d92bfddb058c4ab06d73d2f32bb35
- integration-tests/src/test/java/vn/nhom6/railway/tests/ConcurrentBookingRunner.java SHA256=2e24898bea0d8da73df81cc67102b3aade4494be4bb84b47dac03c4fd034e7d0
- integration-tests/src/test/java/vn/nhom6/railway/tests/ReadBarrierAndRetryTest.java SHA256=6fb4462d2df78fc4f35c897125ff9cc410c22dd92df4cbc23791d9f4bc5ecdca

### Maven fixture output — selected actual lines

Full raw local log SHA256: a928ea45bcf48290f4d560dd26387a6d0ddbba7ad1910b1d5ea0d62d27c9d35f
~~~text
[INFO] Running vn.nhom6.railway.tests.ConcurrentBookingRunner
[INFO] Tests run: 8, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 0.934 s -- in vn.nhom6.railway.tests.ConcurrentBookingRunner
[INFO] Running vn.nhom6.railway.tests.ReadBarrierAndRetryTest
[INFO] Tests run: 14, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 1.444 s -- in vn.nhom6.railway.tests.ReadBarrierAndRetryTest
[INFO] Tests run: 22, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
[INFO] Total time:  4.697 s
MODE=FAKE_TCP scenario=NORMAL; real_Raft_G5=NOT_RUN
LOAD_READY clients=6 seat=G05 startLatch=shared; releasing
client=1 requestId=9c21f181-9a73-4f59-a593-970e71354d97 messageId=44d3acc3-7db1-4e48-8287-fac88550ddd0 trip=SE-001 seat=G05 latencyMs=101.390 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED appliedLogIndex=3 detail=BOOK_TICKET_RESPONSE
client=2 requestId=c2496b7e-8a13-4aa1-b2b6-9536f3335c04 messageId=3b4d17bd-755f-451a-829f-420ce4b5ac57 trip=SE-001 seat=G05 latencyMs=101.509 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED appliedLogIndex=4 detail=BOOK_TICKET_RESPONSE
client=3 requestId=e631e592-e136-450c-a6d9-4ed4f63a1245 messageId=c2e0af0f-d863-4bfd-ba1b-5997dea8e839 trip=SE-001 seat=G05 latencyMs=101.522 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED appliedLogIndex=6 detail=BOOK_TICKET_RESPONSE
client=4 requestId=a3e15012-08c2-4465-a20a-79cc55df1972 messageId=4b395b93-3532-4688-8532-de0a6afdc66e trip=SE-001 seat=G05 latencyMs=101.517 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED appliedLogIndex=5 detail=BOOK_TICKET_RESPONSE
client=5 requestId=b1be153c-0efb-4f17-b5d1-e88bc29ee645 messageId=7561fa64-9066-4030-be25-ec7d756ed9ca trip=SE-001 seat=G05 latencyMs=101.287 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED appliedLogIndex=2 detail=BOOK_TICKET_RESPONSE
client=6 requestId=bd4d1632-bc83-4d9c-9aa4-98bdcaeea3dd messageId=9e4cf5a8-2684-4fb4-a5e8-cec8d0a9a181 trip=SE-001 seat=G05 latencyMs=101.437 outcome=CONFIRMED reasonCode=null appliedLogIndex=1 detail=BOOK_TICKET_RESPONSE
~~~

### Rehearsal đầy đủ — FAKE_ONLY

Local: C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\final-sequence-None\rehearsal.log; SHA256=c56c67f34e7d529095915477e2484b7cc39e2dc11984301675b3b22487a57555
~~~text
2026-11-29T19:00:48.4329046Z DRY_RUN source=b9fc53f83cdd4ccad41fa820795b955d48598055 proofSHA256=274951F796DDECAD1718E283AA631D5D7E87486F6CE3607FA23172D37091BCF2; all fault/book state below FAKE_ONLY
2026-11-29T19:00:48.6023005Z FAKE_SNAPSHOT phase=00-baseline live=5/5 term=8 commit=10
2026-11-29T19:00:48.6128304Z G8-01 FAKE_BOOK G02 requestId=38533394-cb46-4206-929a-4b31f99b68d2 outcome=CONFIRMED fixtureOnly=true (no TCP/DB G02)
2026-11-29T19:00:48.6725391Z FAKE_SNAPSHOT phase=01-book-g02 live=5/5 term=8 commit=11
2026-11-29T19:00:48.6890825Z G8-02 FAKE_TCP_EVIDENCE client=1 requestId=9c21f181-9a73-4f59-a593-970e71354d97 messageId=44d3acc3-7db1-4e48-8287-fac88550ddd0 trip=SE-001 seat=G05 latencyMs=101.390 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED
2026-11-29T19:00:48.6905835Z G8-02 FAKE_TCP_EVIDENCE client=2 requestId=c2496b7e-8a13-4aa1-b2b6-9536f3335c04 messageId=3b4d17bd-755f-451a-829f-420ce4b5ac57 trip=SE-001 seat=G05 latencyMs=101.509 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED
2026-11-29T19:00:48.6920837Z G8-02 FAKE_TCP_EVIDENCE client=3 requestId=e631e592-e136-450c-a6d9-4ed4f63a1245 messageId=c2e0af0f-d863-4bfd-ba1b-5997dea8e839 trip=SE-001 seat=G05 latencyMs=101.522 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED
2026-11-29T19:00:48.6935851Z G8-02 FAKE_TCP_EVIDENCE client=4 requestId=a3e15012-08c2-4465-a20a-79cc55df1972 messageId=4b395b93-3532-4688-8532-de0a6afdc66e trip=SE-001 seat=G05 latencyMs=101.517 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED
2026-11-29T19:00:48.6950848Z G8-02 FAKE_TCP_EVIDENCE client=5 requestId=b1be153c-0efb-4f17-b5d1-e88bc29ee645 messageId=7561fa64-9066-4030-be25-ec7d756ed9ca trip=SE-001 seat=G05 latencyMs=101.287 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED
2026-11-29T19:00:48.6970987Z G8-02 FAKE_TCP_EVIDENCE client=6 requestId=bd4d1632-bc83-4d9c-9aa4-98bdcaeea3dd messageId=9e4cf5a8-2684-4fb4-a5e8-cec8d0a9a181 trip=SE-001 seat=G05 latencyMs=101.437 outcome=CONFIRMED reasonCode=null
2026-11-29T19:00:48.6990997Z G8-02 fixture effect attached to rehearsal model; separate loopback test session, NOT one real cluster run
2026-11-29T19:00:48.7858258Z FAKE_SNAPSHOT phase=02-g05-concurrency live=5/5 term=8 commit=12
2026-11-29T19:00:48.7923442Z G8-03 FAKE_KILL oldLeader=node-3 newLeader=node-2; no real process stopped
2026-11-29T19:00:48.9121309Z FAKE_SNAPSHOT phase=03-kill-leader live=4/5 term=9 commit=12
2026-11-29T19:00:48.9141366Z G8-04 FAKE_BOOK G07 requestId=404edd79-ed35-4392-8783-21fb43cdb41f live=2/5 outcome=UNKNOWN error=NO_QUORUM; model does not apply
2026-11-29T19:00:49.0190790Z FAKE_SNAPSHOT phase=04-two-of-five live=2/5 term=9 commit=12
2026-11-29T19:00:49.1133494Z FAKE_SNAPSHOT phase=05-recovery live=5/5 term=9 commit=12
2026-11-29T19:00:49.1198728Z G8-05 FAKE_RECOVERY 5/5; fixtureEffects G02=1 G05=1; no real catch-up/SQL assertion
2026-11-29T19:00:49.1213717Z FINAL rehearsalExit=0; G8_LIVE=NOT_RUN; any fixture PASS is NOT real acceptance
~~~

### Negative control thiếu dữ liệu concurrency

Local: C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\final-sequence-BadConcurrency\rehearsal.log; SHA256=1b92c043ac18231a024d056fefb321bde4e5519e761550fc0f5600154cc3647b
~~~text
2026-11-29T19:00:49.1364617Z DRY_RUN source=b9fc53f83cdd4ccad41fa820795b955d48598055 proofSHA256=274951F796DDECAD1718E283AA631D5D7E87486F6CE3607FA23172D37091BCF2; all fault/book state below FAKE_ONLY
2026-11-29T19:00:49.1702499Z FAKE_SNAPSHOT phase=00-baseline live=5/5 term=8 commit=10
2026-11-29T19:00:49.1722432Z G8-01 FAKE_BOOK G02 requestId=1c8d2325-ae74-43cc-9f70-b7dd5ed392ec outcome=CONFIRMED fixtureOnly=true (no TCP/DB G02)
2026-11-29T19:00:49.2150094Z FAKE_SNAPSHOT phase=01-book-g02 live=5/5 term=8 commit=11
2026-11-29T19:00:49.2341269Z FAIL Missing six distinct fixture requestIds
2026-11-29T19:00:49.2969364Z FAKE_SNAPSHOT phase=05-recovery live=5/5 term=8 commit=11
2026-11-29T19:00:49.2989497Z G8-05 FAKE_RECOVERY 5/5; fixtureEffects G02=1 G05=0; no real catch-up/SQL assertion
2026-11-29T19:00:49.3004715Z FINAL rehearsalExit=1; G8_LIVE=NOT_RUN; any fixture PASS is NOT real acceptance
~~~

### Negative control recovery lỗi

Local: C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\final-sequence-NoRecovery\rehearsal.log; SHA256=814b363fc39f9d3e083c0082e93d9b703c6eb9627d3063baab86aa1fa0d6a837
~~~text
2026-11-29T19:00:49.3130225Z DRY_RUN source=b9fc53f83cdd4ccad41fa820795b955d48598055 proofSHA256=274951F796DDECAD1718E283AA631D5D7E87486F6CE3607FA23172D37091BCF2; all fault/book state below FAKE_ONLY
2026-11-29T19:00:49.3504344Z FAKE_SNAPSHOT phase=00-baseline live=5/5 term=8 commit=10
2026-11-29T19:00:49.3530365Z G8-01 FAKE_BOOK G02 requestId=f57f8171-72d4-45c1-9cf9-fb06413f2ff5 outcome=CONFIRMED fixtureOnly=true (no TCP/DB G02)
2026-11-29T19:00:49.3971579Z FAKE_SNAPSHOT phase=01-book-g02 live=5/5 term=8 commit=11
2026-11-29T19:00:49.4031916Z G8-02 FAKE_TCP_EVIDENCE client=1 requestId=9c21f181-9a73-4f59-a593-970e71354d97 messageId=44d3acc3-7db1-4e48-8287-fac88550ddd0 trip=SE-001 seat=G05 latencyMs=101.390 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED
2026-11-29T19:00:49.4046918Z G8-02 FAKE_TCP_EVIDENCE client=2 requestId=c2496b7e-8a13-4aa1-b2b6-9536f3335c04 messageId=3b4d17bd-755f-451a-829f-420ce4b5ac57 trip=SE-001 seat=G05 latencyMs=101.509 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED
2026-11-29T19:00:49.4062022Z G8-02 FAKE_TCP_EVIDENCE client=3 requestId=e631e592-e136-450c-a6d9-4ed4f63a1245 messageId=c2e0af0f-d863-4bfd-ba1b-5997dea8e839 trip=SE-001 seat=G05 latencyMs=101.522 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED
2026-11-29T19:00:49.4082206Z G8-02 FAKE_TCP_EVIDENCE client=4 requestId=a3e15012-08c2-4465-a20a-79cc55df1972 messageId=4b395b93-3532-4688-8532-de0a6afdc66e trip=SE-001 seat=G05 latencyMs=101.517 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED
2026-11-29T19:00:49.4097280Z G8-02 FAKE_TCP_EVIDENCE client=5 requestId=b1be153c-0efb-4f17-b5d1-e88bc29ee645 messageId=7561fa64-9066-4030-be25-ec7d756ed9ca trip=SE-001 seat=G05 latencyMs=101.287 outcome=REJECTED reasonCode=SEAT_ALREADY_BOOKED
2026-11-29T19:00:49.4117305Z G8-02 FAKE_TCP_EVIDENCE client=6 requestId=bd4d1632-bc83-4d9c-9aa4-98bdcaeea3dd messageId=9e4cf5a8-2684-4fb4-a5e8-cec8d0a9a181 trip=SE-001 seat=G05 latencyMs=101.437 outcome=CONFIRMED reasonCode=null
2026-11-29T19:00:49.4137283Z G8-02 fixture effect attached to rehearsal model; separate loopback test session, NOT one real cluster run
2026-11-29T19:00:49.4784709Z FAKE_SNAPSHOT phase=02-g05-concurrency live=5/5 term=8 commit=12
2026-11-29T19:00:49.4804714Z G8-03 FAKE_KILL oldLeader=node-3 newLeader=node-2; no real process stopped
2026-11-29T19:00:49.5376258Z FAKE_SNAPSHOT phase=03-kill-leader live=4/5 term=9 commit=12
2026-11-29T19:00:49.5391204Z G8-04 FAKE_BOOK G07 requestId=7620642b-e95d-494b-bbb5-a2683c9ac854 live=2/5 outcome=UNKNOWN error=NO_QUORUM; model does not apply
2026-11-29T19:00:49.6024925Z FAKE_SNAPSHOT phase=04-two-of-five live=2/5 term=9 commit=12
2026-11-29T19:00:49.6049916Z FAIL recovery: INJECTED recovery failure
2026-11-29T19:00:49.6070021Z FINAL rehearsalExit=1; G8_LIVE=NOT_RUN; any fixture PASS is NOT real acceptance
~~~

### G6 DryRun raw — FAKE fault/collector

Local: C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\g6-dryrun.log; SHA256=4a11798f889c718014a21b69e5cd10bcd81d37b29a5eb5d63dc34c7ade7df994
~~~text
2026-11-29T18:55:26.3732913Z TV6-D26 mode=DryRun baseline=b9fc53f83cdd4ccad41fa820795b955d48598055
2026-11-29T18:55:26.5049498Z ScriptSHA256=603304A1BAEAF91A810983EA9FCA6DEE45E2D6B6360F1B299A5A477EB44C9E0F D25ComposeSHA256=5F98928A8F764C85D7DDC640235621B834CB1378ABA63873376644E3DC3F4C41
2026-11-29T18:55:27.0345005Z D25_COMPOSE node-1 exit=0 PASS; TEST-NET-2 config fixture only, no Docker up/fault/probe
2026-11-29T18:55:27.3548155Z D25_COMPOSE node-2 exit=0 PASS; TEST-NET-2 config fixture only, no Docker up/fault/probe
2026-11-29T18:55:27.6663674Z D25_COMPOSE node-3 exit=0 PASS; TEST-NET-2 config fixture only, no Docker up/fault/probe
2026-11-29T18:55:27.9751458Z D25_COMPOSE node-4 exit=0 PASS; TEST-NET-2 config fixture only, no Docker up/fault/probe
2026-11-29T18:55:28.2949816Z D25_COMPOSE node-5 exit=0 PASS; TEST-NET-2 config fixture only, no Docker up/fault/probe
2026-11-29T18:55:28.3598931Z FAKE action=Inspect node=node-1 exit=0 peers= FAKE_PG_VOLUME_node-1
2026-11-29T18:55:28.3618784Z FAKE action=Inspect node=node-2 exit=0 peers= FAKE_PG_VOLUME_node-2
2026-11-29T18:55:28.3638880Z FAKE action=Inspect node=node-3 exit=0 peers= FAKE_PG_VOLUME_node-3
2026-11-29T18:55:28.3643882Z FAKE action=Inspect node=node-4 exit=0 peers= FAKE_PG_VOLUME_node-4
2026-11-29T18:55:28.3653863Z FAKE action=Inspect node=node-5 exit=0 peers= FAKE_PG_VOLUME_node-5
2026-11-29T18:55:28.3864244Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"LEADER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.4210446Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"LEADER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.4230457Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"LEADER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.4260477Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"LEADER","term":8,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":8,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.4576527Z FAKE action=Mesh node=node-1 exit=0 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.4601543Z FAKE action=Mesh node=node-1 exit=0 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.4611528Z FAKE action=Mesh node=node-1 exit=0 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.4621522Z FAKE action=Mesh node=node-1 exit=0 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.4641861Z FAKE action=Mesh node=node-2 exit=0 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.4651624Z FAKE action=Mesh node=node-2 exit=0 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.4671748Z FAKE action=Mesh node=node-2 exit=0 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.4686777Z FAKE action=Mesh node=node-2 exit=0 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.4706773Z FAKE action=Mesh node=node-3 exit=0 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.4721775Z FAKE action=Mesh node=node-3 exit=0 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.4736781Z FAKE action=Mesh node=node-3 exit=0 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.4751774Z FAKE action=Mesh node=node-3 exit=0 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.4771883Z FAKE action=Mesh node=node-4 exit=0 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.4781924Z FAKE action=Mesh node=node-4 exit=0 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.4796918Z FAKE action=Mesh node=node-4 exit=0 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.4806913Z FAKE action=Mesh node=node-4 exit=0 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.4821910Z FAKE action=Mesh node=node-5 exit=0 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.4841913Z FAKE action=Mesh node=node-5 exit=0 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.4872059Z FAKE action=Mesh node=node-5 exit=0 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.4902116Z FAKE action=Mesh node=node-5 exit=0 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.4937103Z MESH mode=Fake open=20 blocked=0 partition=False (transport only; no AC09 claim)
2026-11-29T18:55:28.4970861Z FAKE action=Logs node=node-1 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.4982238Z FAKE action=Logs node=node-2 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.4992225Z FAKE action=Logs node=node-3 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.5002259Z FAKE action=Logs node=node-4 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.5017374Z FAKE action=Logs node=node-5 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.5042436Z COLLECT phase=baseline attempted=5 errors=0
2026-11-29T18:55:28.5052421Z TC-G6-RUNNER-KILL selectedLeader=node-4; D21 stop timeout=1; G6_ACCEPTANCE=NOT_RUN
2026-11-29T18:55:28.5197977Z FAKE action=Kill node=node-4 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.5313285Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":false,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.5333286Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":false,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.5363352Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":false,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.5398485Z FAKE action=Restart node=node-4 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.5413491Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.5493724Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.5518875Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.5543881Z FAKE action=Logs node=node-1 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.5548866Z FAKE action=Logs node=node-2 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.5563967Z FAKE action=Logs node=node-3 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.5573985Z FAKE action=Logs node=node-4 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.5583970Z FAKE action=Logs node=node-5 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.5588951Z COLLECT phase=restarted attempted=5 errors=0
2026-11-29T18:55:28.5734196Z FAKE action=Partition node=node-1 exit=0 peers=node-4,node-5 FAKE_ONLY
2026-11-29T18:55:28.5749206Z FAKE action=Partition node=node-2 exit=0 peers=node-4,node-5 FAKE_ONLY
2026-11-29T18:55:28.5759262Z FAKE action=Partition node=node-3 exit=0 peers=node-4,node-5 FAKE_ONLY
2026-11-29T18:55:28.5774330Z FAKE action=Partition node=node-4 exit=0 peers=node-1,node-2,node-3 FAKE_ONLY
2026-11-29T18:55:28.5784386Z FAKE action=Partition node=node-5 exit=0 peers=node-1,node-2,node-3 FAKE_ONLY
2026-11-29T18:55:28.5804377Z FAKE action=Mesh node=node-1 exit=0 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.5814387Z FAKE action=Mesh node=node-1 exit=0 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.5824387Z FAKE action=Mesh node=node-1 exit=1 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.5834389Z FAKE action=Mesh node=node-1 exit=1 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.5849386Z FAKE action=Mesh node=node-2 exit=0 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.5869516Z FAKE action=Mesh node=node-2 exit=0 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.5889563Z FAKE action=Mesh node=node-2 exit=1 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.5904570Z FAKE action=Mesh node=node-2 exit=1 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.5929554Z FAKE action=Mesh node=node-3 exit=0 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.5944566Z FAKE action=Mesh node=node-3 exit=0 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.5959615Z FAKE action=Mesh node=node-3 exit=1 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.5979660Z FAKE action=Mesh node=node-3 exit=1 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.5989690Z FAKE action=Mesh node=node-4 exit=1 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.6010641Z FAKE action=Mesh node=node-4 exit=1 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.6025716Z FAKE action=Mesh node=node-4 exit=1 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.6045718Z FAKE action=Mesh node=node-4 exit=0 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.6070810Z FAKE action=Mesh node=node-5 exit=1 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.6090858Z FAKE action=Mesh node=node-5 exit=1 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.6110916Z FAKE action=Mesh node=node-5 exit=1 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.6130980Z FAKE action=Mesh node=node-5 exit=0 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.6146091Z MESH mode=Fake open=8 blocked=12 partition=True (transport only; no AC09 claim)
2026-11-29T18:55:28.6166721Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.6261871Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.6292057Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.6307028Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.6327022Z FAKE action=Logs node=node-1 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.6342028Z FAKE action=Logs node=node-2 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.6352035Z FAKE action=Logs node=node-3 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.6362077Z FAKE action=Logs node=node-4 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.6367118Z FAKE action=Logs node=node-5 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.6519681Z COLLECT phase=partition-both-sides attempted=5 errors=0
2026-11-29T18:55:28.6649910Z FAKE action=Heal node=node-1 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.6665029Z FAKE action=Heal node=node-2 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.6675040Z FAKE action=Heal node=node-3 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.6685101Z FAKE action=Heal node=node-4 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.6700085Z FAKE action=Heal node=node-5 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.6715089Z FAKE action=Mesh node=node-1 exit=0 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.6725101Z FAKE action=Mesh node=node-1 exit=0 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.6730104Z FAKE action=Mesh node=node-1 exit=0 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.6740103Z FAKE action=Mesh node=node-1 exit=0 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.6750097Z FAKE action=Mesh node=node-2 exit=0 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.6760156Z FAKE action=Mesh node=node-2 exit=0 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.6770213Z FAKE action=Mesh node=node-2 exit=0 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.6780216Z FAKE action=Mesh node=node-2 exit=0 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.6790215Z FAKE action=Mesh node=node-3 exit=0 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.6795202Z FAKE action=Mesh node=node-3 exit=0 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.6805205Z FAKE action=Mesh node=node-3 exit=0 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.6810218Z FAKE action=Mesh node=node-3 exit=0 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.6825220Z FAKE action=Mesh node=node-4 exit=0 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.6830214Z FAKE action=Mesh node=node-4 exit=0 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.6840204Z FAKE action=Mesh node=node-4 exit=0 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.6850200Z FAKE action=Mesh node=node-4 exit=0 peers=node-5 FAKE_ONLY
2026-11-29T18:55:28.6860237Z FAKE action=Mesh node=node-5 exit=0 peers=node-1 FAKE_ONLY
2026-11-29T18:55:28.6880345Z FAKE action=Mesh node=node-5 exit=0 peers=node-2 FAKE_ONLY
2026-11-29T18:55:28.6890332Z FAKE action=Mesh node=node-5 exit=0 peers=node-3 FAKE_ONLY
2026-11-29T18:55:28.6910335Z FAKE action=Mesh node=node-5 exit=0 peers=node-4 FAKE_ONLY
2026-11-29T18:55:28.6920323Z MESH mode=Fake open=20 blocked=0 partition=False (transport only; no AC09 claim)
2026-11-29T18:55:28.6935310Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.6950313Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.6980397Z STATUS mode=Fake [{"nodeId":"node-1","online":true,"storageHealthy":true,"role":"LEADER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-2","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-3","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-4","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43},{"nodeId":"node-5","online":true,"storageHealthy":true,"role":"FOLLOWER","term":9,"commitIndex":43,"lastApplied":43}]
2026-11-29T18:55:28.7005498Z FAKE action=Logs node=node-1 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.7035490Z FAKE action=Logs node=node-2 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.7050485Z FAKE action=Logs node=node-3 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.7065622Z FAKE action=Logs node=node-4 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.7075622Z FAKE action=Logs node=node-5 exit=0 peers= FAKE_ONLY
2026-11-29T18:55:28.7080681Z COLLECT phase=finally attempted=5 errors=0
2026-11-29T18:55:28.7125659Z FAKE action=Inspect node=node-4 exit=0 peers= FAKE_PG_VOLUME_node-4
2026-11-29T18:55:28.7150654Z FAKE action=Inspect node=node-3 exit=0 peers= FAKE_PG_VOLUME_node-3
2026-11-29T18:55:28.7171074Z FAKE action=Inspect node=node-2 exit=0 peers= FAKE_PG_VOLUME_node-2
2026-11-29T18:55:28.7186065Z FAKE action=Inspect node=node-5 exit=0 peers= FAKE_PG_VOLUME_node-5
2026-11-29T18:55:28.7211063Z FAKE action=Inspect node=node-1 exit=0 peers= FAKE_PG_VOLUME_node-1
2026-11-29T18:55:28.7226056Z RUNNER PASS mode=Fake; kill/restart/partition/heal/log orchestration only; G6_ACCEPTANCE=NOT_RUN
2026-11-29T18:55:28.7236059Z DRY_RUN PASS; no remote/TCP/firewall/Docker mutations performed
2026-11-29T18:55:28.7296174Z FINAL mode=DryRun exit=0; D26 runner/dry-run separate from G6. G6 fault/business/SQL acceptance: CHUA_NGHIEM_THU / NOT_RUN.
~~~

### Collector cũ thử dữ liệu thật — BLOCKED

Local: C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\existing-cluster-readonly.log; SHA256=eb3a41acd6289545a072f91e73c404007c0ff361c54d5133046849420a8fdc02
~~~text
TV6-D12 | REAL LOG/STATUS COLLECTION | supplemental run, not historical D12 execution
CollectedAtUTC=2026-11-29T18:55:51.7701008Z; Host=HOANGDAT
GitCommit=b9fc53f83cdd4ccad41fa820795b955d48598055; Branch=dat
Compose=D:\HTPT\docker\compose.dev.yml; Evidence=C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\existing-cluster-readonly; RequestId=
Command: scripts/collect-logs.ps1 -ComposeFile 'docker/compose.dev.yml' -OutputDirectory 'C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\existing-cluster-readonly' -RequestId '' -TimeoutMs 750 -Tail 120
Contract: SPEC-03 NODE_STATUS; diagnostics are local observations, not proof of quorum/commit.
Legacy result replaced: offline/static config checks did not prove runtime logging or privacy.
node-1 status=UNKNOWN role/term/index=null client=9101 error=Connect timeout logsExit=-1
node-2 status=UNKNOWN role/term/index=null client=9102 error=Connect timeout logsExit=-1
node-3 status=UNKNOWN role/term/index=null client=9103 error=Connect timeout logsExit=-1
node-4 status=UNKNOWN role/term/index=null client=9104 error=Connect timeout logsExit=-1
node-5 status=UNKNOWN role/term/index=null client=9105 error=Connect timeout logsExit=-1
COLLECT-01 BLOCKED: nonempty real Docker node logs=0/5
COLLECT-02 BLOCKED: correlated NODE_STATUS responses=0/5; schema result is recorded separately.
OBSERVATION-CHECK: applied<=commit violations=0 among 0 samples; not a Raft safety test.
OBSERVED leaders=0: ; sequential local samples, not an atomic cluster snapshot.
Quorum/safety/privacy: NOT_RUN. Reachable client ports, log patterns, or a config comment cannot prove these.
COLLECT-03 NOT_RUN: supply -RequestId to prove a cross-node business-request trace.
Failure scenario IDs (catalog only; fault actions were NOT_RUN in this collection):
  FS-01 TC-AC05A follower crash : NOT_RUN
  FS-02 TC-AC05B two-node crash : NOT_RUN
  FS-03 TC-AC06 majority loss : NOT_RUN
  FS-04 TC-AC07 leader crash/re-election : NOT_RUN
  FS-05 TC-AC08 restart/catch-up : NOT_RUN
  FS-06 TC-AC09 partition 3-2 : NOT_RUN
  FS-07 TC-AC10 response drop/retry : NOT_RUN
If COLLECT-03 is BLOCKED with working nodes, coordinate requestId runtime instrumentation with TV3/TV4/TV5; do not inject fake log lines.
Current runtime uses java.util.logging for TCP/dispatcher paths; logback.xml MDC configuration alone is not evidence those paths emit requestId.
SourceScriptSHA256=6451400173D9334395CED93B27FD3EE0B5BB47F21B7A11D860A636EE8EB62541
~~~

### Docker Engine error thực tế

Local: C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\existing-cluster-readonly\docker-version.log; SHA256=aa06985938b28c25f1e11320a501996474a2a1d62248f71d511b800125882771
~~~text

failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine; check if the path is correct and if the daemon is running: open //./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified.
~~~

### Collector Host manifest thực tế — code 2

Local: C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\final-host\read-only-node-1\collector.json; SHA256=cab829178978bc379d46f9766aba6dc223130474a66a4e83c1f96a3603229b9d
~~~text
{
    "mode":  "Host",
    "acceptance":  "NOT_EVALUATED",
    "finishedAtUtc":  "2026-11-29T19:00:58.6104432Z",
    "commands":  [
                     {
                         "file":  "node-1.log",
                         "command":  "docker",
                         "arguments":  [
                                           "logs",
                                           "--timestamps",
                                           "--tail",
                                           "3000",
                                           "railway-backend-node-1"
                                       ],
                         "exit":  1,
                         "atUtc":  "2026-11-29T19:00:49.8141081Z"
                     },
                     {
                         "file":  "node-1-postgres.log",
                         "command":  "docker",
                         "arguments":  [
                                           "logs",
                                           "--timestamps",
                                           "--tail",
                                           "3000",
                                           "railway-postgres-1"
                                       ],
                         "exit":  1,
                         "atUtc":  "2026-11-29T19:00:49.9605224Z"
                     },
                     {
                         "file":  "railway-backend-node-1-inspect.txt",
                         "command":  "docker",
                         "arguments":  [
                                           "inspect",
                                           "--format",
                                           "{{.Id}} image={{.Image}} status={{.State.Status}} mounts={{json .Mounts}}",
                                           "railway-backend-node-1"
                                       ],
                         "exit":  1,
                         "atUtc":  "2026-11-29T19:00:50.1121093Z"
                     },
                     {
                         "file":  "railway-postgres-1-inspect.txt",
                         "command":  "docker",
                         "arguments":  [
                                           "inspect",
                                           "--format",
                                           "{{.Id}} image={{.Image}} status={{.State.Status}} mounts={{json .Mounts}}",
                                           "railway-postgres-1"
                                       ],
                         "exit":  1,
                         "atUtc":  "2026-11-29T19:00:50.2623936Z"
                     },
                     {
                         "file":  "node-1-sql.txt",
                         "command":  "docker",
                         "arguments":  [
                                           "exec",
                                           "railway-postgres-1",
                                           "psql",
                                           "--no-psqlrc",
                                           "--set",
                                           "ON_ERROR_STOP=1",
                                           "--username",
                                           "railway",
                                           "--dbname",
                                           "railway_node1",
                                           "--tuples-only",
                                           "--no-align",
                                           "--command",
                                           "BEGIN TRANSACTION READ ONLY; SELECT json_build_object(\u0027nodeId\u0027,\u0027node-1\u0027,\u0027term\u0027,(SELECT current_term FROM raft_meta WHERE singleton=1),\u0027lastApplied\u0027,(SELECT last_applied FROM raft_apply_progress WHERE singleton=1),\u0027seats\u0027,(SELECT json_agg(s) FROM (SELECT seat_id,status FROM seats WHERE trip_id=\u0027SE-001\u0027 ORDER BY seat_id) s),\u0027active\u0027,(SELECT json_agg(t) FROM (SELECT trip_id,seat_id,count(*) FROM tickets WHERE status=\u0027ACTIVE\u0027 GROUP BY trip_id,seat_id ORDER BY trip_id,seat_id) t),\u0027requests\u0027,(SELECT json_agg(r) FROM (SELECT request_id,state,reason_code,applied_log_index FROM request_results ORDER BY request_id) r)); COMMIT;"
                                       ],
                         "exit":  1,
                         "atUtc":  "2026-11-29T19:00:50.4194094Z"
                     },
                     {
                         "file":  "status.json",
                         "command":  "powershell.exe",
                         "arguments":  [
                                           "-NoProfile",
                                           "-NonInteractive",
                                           "-File",
                                           "D:\\HTPT\\scripts\\select-leader.ps1",
                                           "-Endpoints",
                                           "node-1@127.0.0.1:9101,node-2@127.0.0.1:9102,node-3@127.0.0.1:9103,node-4@127.0.0.1:9104,node-5@127.0.0.1:9105",
                                           "-AsJson",
                                           "-Quiet"
                                       ],
                         "exit":  2,
                         "atUtc":  "2026-11-29T19:00:58.6084438Z"
                     }
                 ],
    "exit":  2,
    "nodeId":  "node-1",
    "startedAtUtc":  "2026-11-29T19:00:49.6365621Z",
    "phase":  "read-only-node-1",
    "host":  "HOANGDAT",
    "errors":  [
                   "node-1.log actual exit=1",
                   "node-1-postgres.log actual exit=1",
                   "railway-backend-node-1-inspect.txt actual exit=1",
                   "railway-postgres-1-inspect.txt actual exit=1",
                   "node-1-sql.txt actual exit=1"
               ]
}
~~~

### Collector Host SQL raw — không thực thi được

Local: C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\final-host\read-only-node-1\node-1-sql.txt; SHA256=2ce2a6b4c57ac2a3e6f5f8ba59f1b5c7846d26196355762c7f3964088b3f1b7c
~~~text
failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine; check if the path is correct and if the daemon is running: open //./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified.
~~~

### Gói D29 Verify thực tế — INCOMPLETE

Local: C:\Users\dattr\AppData\Local\Temp\railway-tv6-d30\d29-package-verify.log; SHA256=028e82491ce73992e9d28aca4ae8faf8c5f4e598b9290f11828fc795a5a84e86
~~~text
2026-11-29T19:01:21.2030857Z TV6-D29 action=Verify checkerSHA256=E60A9EFE2ACBB00801C7D54C41501136DD6D92BFDDB058C4AB06D73D2F32BB35
2026-11-29T19:01:23.0880973Z CHECKSUM_VERIFY PASS count=476 (integrity only; not release approval)
2026-11-29T19:01:23.1246967Z KHONG_DAT INCOMPLETE: Client D29 jpackage ZIP has not been received; log from another machine is not a local artifact; Monitor runtime/lib offline handoff not supplied; source alone cannot launch JavaFX offline
2026-11-29T19:01:23.1267088Z FINAL exit=2; NO_TAG_CREATION; no volume deletion or journal cleanup
~~~

### Collector fixture / integrity từng phase

| Phase | Mode | collector result | Node fixture logs | checksum data files | manifest SHA256 |
|---|---|---|---|---|---|
| 00-baseline | Fixture | 0 | 5 | 8 | e6fee6874f7dd820abf17be528bd7eceb42f23feeb76d4e531c72a2d0ad6a128 |
| 01-book-g02 | Fixture | 0 | 5 | 8 | 4398929fc54dcb0b226ac7fda0a66aa8bb7e4196cef2fc57d2802297c16d0570 |
| 02-g05-concurrency | Fixture | 0 | 5 | 8 | 89ca181e0cde62c786fdb1370351d07f2e0ffc9baf40804de97d6792b5e0f76f |
| 03-kill-leader | Fixture | 0 | 5 | 8 | 16ae1986dd4ca356118c5462da0449609732fbb8dc69451965f449307d9d2830 |
| 04-two-of-five | Fixture | 0 | 5 | 8 | a47a05e6ff6cd469903c86a8f76c233ffe9e8029a01c3802457c98546a5c3185 |
| 05-recovery | Fixture | 0 | 5 | 8 | 89404ff07c4a617f698e2be465b0009b88ff8ad939bff7ce464e0c2d273dc06b |

Actual checksum verification: 00-baseline

~~~text
2026-11-29T19:00:59.1899303Z TV6-D29 action=Verify checkerSHA256=E60A9EFE2ACBB00801C7D54C41501136DD6D92BFDDB058C4AB06D73D2F32BB35
2026-11-29T19:00:59.3381109Z CHECKSUM_VERIFY PASS count=8 (integrity only; not release approval)
2026-11-29T19:00:59.3401190Z FINAL exit=0; NO_TAG_CREATION; no volume deletion or journal cleanup
~~~


Actual checksum verification: 01-book-g02

~~~text
2026-11-29T19:00:59.8526034Z TV6-D29 action=Verify checkerSHA256=E60A9EFE2ACBB00801C7D54C41501136DD6D92BFDDB058C4AB06D73D2F32BB35
2026-11-29T19:01:00.0069409Z CHECKSUM_VERIFY PASS count=8 (integrity only; not release approval)
2026-11-29T19:01:00.0094535Z FINAL exit=0; NO_TAG_CREATION; no volume deletion or journal cleanup
~~~


Actual checksum verification: 02-g05-concurrency

~~~text
2026-11-29T19:01:00.5726916Z TV6-D29 action=Verify checkerSHA256=E60A9EFE2ACBB00801C7D54C41501136DD6D92BFDDB058C4AB06D73D2F32BB35
2026-11-29T19:01:00.7191044Z CHECKSUM_VERIFY PASS count=8 (integrity only; not release approval)
2026-11-29T19:01:00.7211065Z FINAL exit=0; NO_TAG_CREATION; no volume deletion or journal cleanup
~~~


Actual checksum verification: 03-kill-leader

~~~text
2026-11-29T19:01:01.2267381Z TV6-D29 action=Verify checkerSHA256=E60A9EFE2ACBB00801C7D54C41501136DD6D92BFDDB058C4AB06D73D2F32BB35
2026-11-29T19:01:01.3671421Z CHECKSUM_VERIFY PASS count=8 (integrity only; not release approval)
2026-11-29T19:01:01.3696444Z FINAL exit=0; NO_TAG_CREATION; no volume deletion or journal cleanup
~~~


Actual checksum verification: 04-two-of-five

~~~text
2026-11-29T19:01:01.8547851Z TV6-D29 action=Verify checkerSHA256=E60A9EFE2ACBB00801C7D54C41501136DD6D92BFDDB058C4AB06D73D2F32BB35
2026-11-29T19:01:01.9712226Z CHECKSUM_VERIFY PASS count=8 (integrity only; not release approval)
2026-11-29T19:01:01.9732376Z FINAL exit=0; NO_TAG_CREATION; no volume deletion or journal cleanup
~~~


Actual checksum verification: 05-recovery

~~~text
2026-11-29T19:01:02.4371915Z TV6-D29 action=Verify checkerSHA256=E60A9EFE2ACBB00801C7D54C41501136DD6D92BFDDB058C4AB06D73D2F32BB35
2026-11-29T19:01:02.5657376Z CHECKSUM_VERIFY PASS count=8 (integrity only; not release approval)
2026-11-29T19:01:02.5682451Z FINAL exit=0; NO_TAG_CREATION; no volume deletion or journal cleanup
~~~

### Test driver outcome

Driver full log SHA256=43f5c6b694320b7f58bcce428cdd8432894e33918e54dea9eafe255079d37182
~~~text
CASE=None ACTUAL_RESULT=0 EXPECTED=0
CASE=BadConcurrency ACTUAL_RESULT=1 EXPECTED=1
CASE=NoRecovery ACTUAL_RESULT=1 EXPECTED=1
DUPLICATE_ROOT_EXPECTED_ERROR=Rehearsal requires a fresh evidence root
HOST_COLLECTION_ACTUAL_RESULT=2
TOOLS_TEST_COMPLETED
~~~

### Ví dụ log fixture — tuyệt đối không dùng làm Node log thật

~~~text
FAKE_ONLY phase=04-two-of-five nodeId=node-1 term=9 commitIndex=12 lastApplied=12 requestIds=38533394-cb46-4206-929a-4b31f99b68d2,9c21f181-9a73-4f59-a593-970e71354d97,c2496b7e-8a13-4aa1-b2b6-9536f3335c04,e631e592-e136-450c-a6d9-4ed4f63a1245,a3e15012-08c2-4465-a20a-79cc55df1972,b1be153c-0efb-4f17-b5d1-e88bc29ee645,bd4d1632-bc83-4d9c-9aa4-98bdcaeea3dd,404edd79-ed35-4392-8783-21fb43cdb41f
~~~

G8 live vẫn **KHÔNG ĐẠT / NOT_RUN**. Phải chạy và review evidence thật với cả nhóm trước khi đổi trạng thái.
