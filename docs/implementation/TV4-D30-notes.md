# TV4-D30 — Ghi chú tổng duyệt và bàn giao

## Môi trường và release

- Release base: `de781bb0cfa43a2d325a1b60d8fc97df8f5d7fe6`.
- D28 TV4 freeze: `55e19daf9ddf6f5d5bf0f52ecfd8af0cf4cf3c0a`.
- Commit fix TV4: `2d8eb77`.
- Commit test D29: `72bdd90`.
- Môi trường: Docker Desktop, PostgreSQL container `railway-postgres-1`, network `railway-dev-network`, Maven 3.9.11 container `eclipse-temurin-25`.
- Nhánh: `nguyen`.

## Ba câu trả lời

1. **Tại sao 3/5 và mất quorum thì sao**
   - Majority của 5 voter là 3.
   - Khi còn 2/5, Leader không commit lệnh mới và không trả CONFIRMED.
   - Khi hồi phục 3/5, ACK được tính lại và entry mới commit ở index chính xác.
   - Bằng chứng: full Raft suite 813 test PASS; D29 kịch bản 4 đo commit 24 → 24 trong minority → 25 sau quorum.

2. **Rollback suffix**
   - Entry chưa commit tại suffix của Leader cũ có thể bị thay bằng suffix của Leader mới sau rejoin.
   - Chỉ suffix chưa commit bị thay; committed prefix không đổi.
   - Bằng chứng: D29 kịch bản 3, `StaleLeaderLogTest` 10/10 và `AppendEntriesHandlerTest` trong suite.

3. **Crash replay**
   - Term, vote và log là dữ liệu bền vững; `commitIndex` volatile được khôi phục từ durable checkpoint.
   - Entry đã commit nhưng chưa apply được replay, prefix đã apply không replay lại.
   - Bằng chứng: `RaftCrashConsistencyTest` 10/10; D29 kịch bản 5 có durableApplied=1, commitBeforeCrash=2, sau restart commit/lastApplied=2 và outcome `REPLAYED`.

## Bảng lỗi tồn đọng

| Mã | Mô tả | Mức | Chủ sở hữu | Bằng chứng | Đề xuất | Đã sửa |
|---|---|---|---|---|---|---|
| TV4-P2-NODE-LABEL | Một số test harness chưa truyền localId nên commit/replay có thể log `node=?` | P2 | TV4 | Full suite/D29 log | Truyền localId ở runtime/harness cụ thể; hiện fallback là rõ ràng | Có runtime wiring cho ElectionRuntime/RaftElectionService; test fallback còn `?` |
| TV4-P2-BACKTRACK-LABEL | Test BACKTRACK ép nextIndex và gọi coordinator trong harness, nên chỉ chứng minh dòng phát sinh chứ chưa xác minh nhãn runtime `node=<id>` | P2 | TV4 | `FailoverDemoTraceTest.d29StructuredLogsUseNodeIdsWithoutSecrets` | ElectionRuntime đã truyền localId; cần test wiring runtime riêng nếu cần xác minh nhãn production | Không |
| TV4-P1-REPLAY-WIRING | `LogReplayCoordinator` chỉ chạy trong test; chưa được dựng ở ElectionRuntime/NodeMain | P1 | TV4/TV5 | Grep `src/main` không có constructor dùng | TV4/TV5 phối hợp wiring startup trước khi khẳng định crash replay runtime | Không |
| TV4-P1-DISK-SEED | Chính sách re-seed/replacement follower mất disk chưa khóa | P1 | TV4/TV6 | FollowerCatchupTest 13/13 | Chốt re-seed vs replace Node | Không |
| TV2-P1-AWAIT | `RaftApplyAdapter.awaitIndex` timeout/cancellation chưa đầy đủ | P1 | TV2 | Ghi chú D28/D29 | Thêm cancellation contract | Không |
| TV5-P1-CALLBACK | Callback đa luồng ElectionRuntime chưa kết luận | P1 | TV5 | Ghi chú D27 | Rà soát thread-safety | Không |
| TV4-P1-NOOP | NO_OP chỉ append khi `lastLogIndex > commitIndex` | P1 | TV4/TV5 | ElectionRuntime | Giữ invariant và regression test | Có |
| TV6-P0-G6 | G6 vật lý 5 laptop chưa chạy | P0 | TV6 | TV5-D28; không có TV6-D28 | Chạy LAN thật và lưu log | Không |
| TV4-P1-PG-SKIP | Live PostgreSQL đã chạy trong D30; không còn skip trong Raft suite | P1 | TV4/TV6 | 813/813 PG suite, 0 skipped | Giữ gate PG trong CI | Không còn skip ở suite Raft |
| TV4-P2-DEMO | Chưa có log demo D30 do người dùng cung cấp | P2 | TV6/TV4 | NOT_AVAILABLE | Thu thập log thật nếu có demo | Không |

## Kết quả xác minh

- `FailoverDemoTraceTest`: 6/6 PASS, 0 failure/error/skipped.
- Full Raft/Election với PostgreSQL thật: 813/813 PASS, 0 skipped.
- `clean verify backend-node`: 1368 test, 0 failure, 0 error, 2 skipped; BUILD SUCCESS.
- Hai skip của clean verify nằm ở booking/crash-path test theo điều kiện thực thi; không tính là Raft PG suite thực hiện.
- Không có log thật `TV6-D28-result.log` trong `origin/main`.
- Không có live 5 laptop/G6 và không chứng minh TCP 5 máy vật lý trong lượt này.

## Chữ ký bàn giao

**TV4 bàn giao có điều kiện.** Điều kiện: G6 vật lý, demo log người dùng và chính sách follower mất disk vẫn chưa được nghiệm thu.
