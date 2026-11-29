# TV4-D30 — Ban giao replication

## Thu tu kiem tra
- Release co dinh TV4 D28: 55e19daf9ddf6f5d5bf0f52ecfd8af0cf4cf3c0a.
- Base sau merge D30: de781bb.
- Nhánh ký: `nguyen`.
- Source scope: TV4 replication, test, log/evidence; no contract or business module change.

## 3 cau hoi
1. **3/5**
   - Majority cua 5 voter la 3.
   - Khi chi con 2/5, Leader khong advance commit va khong ra CONFIRMED cho lenh moi.
   - Khi heal ve it nhat 3 peer-hop-le hop, ACK xac lap lai matchIndex va current-term entry duoc commit.
   - Bang chung: CommitSafetyTest, PartitionReplicationTest, D29 scenario 4.
   - Gioi han: fake/harness va unit/PG; chua co kill process/5 laptop.

2. **Rollback suffix**
   - Entry chua commit cua Leader cu bi thay bang entry hop le cua Leader moi sau rejoin.
   - Chi suffix chua commit bi truncate; committed prefix bat buoc giong nhau.
   - Bang chung: StaleLeaderLogTest, D29 scenario 3, AppendEntriesHandlerTest.
   - Gioi han: test fake/storage/PG, chua nghiem thu may vat ly.

3. **Crash replay**
   - term/vote/log persist; commitIndex volatile va restart khoi phuc tu checkpoint.
   - Entry da commit nhung chua apply phai replay mot lan; prefix da apply khong bi lap.
   - Bang chung: RaftCrashConsistencyTest, LogReplayCoordinator*Test.
   - Gioi han: 10 case trong test la in-memory/PG gating; chua co process kill hay Docker process restart.

## Loi ton dong
| Ma | Mo ta | Muc | Chu so huu | Bang chung | De xuat | Da sua |
|---|---|---|---|---|---|---|
| TV4-P0-NODE-LABEL | Commit/replay label da duoc sua; can compile lai va kiem log | P0 | TV4 | code D29 | Chay regression va log handler | Co |
| TV4-P1-DISK-SEED | Follower mat disk da ACK co the bi ket; chinh sach re-seed/replace node chua khoa | P1 | TV4/TV6 | FollowerCatchupTest scenario 12 | Review va chot policy | Khong |
| TV2-P1-AWAIT | `RaftApplyAdapter.awaitIndex` chua huy duoc timeout | P1 | TV2 | D28/D29 notes | Them cancellation contract | Khong |
| TV5-P1-CALLBACK | Callback da luong ElectionRuntime chua ket luan | P1 | TV5 | D27/D28 notes | Thread-safety review | Khong |
| TV4-P1-NOOP | NO_OP chi append khi lastLogIndex>commitIndex | P1 | TV4/TV5 | ElectionRuntime | Giu dieu kien va test logging | Co trong code |
| TV6-P0-G6 | 5 laptop/physical G6 NOT_RUN | P0 | TV6 | D26 evidence | Chay fault test vat ly | Khong |
| TV4-P1-PG-SKIP | PG false skip tren Windows khong Docker | P1 | TV4/TV6 | D28/D30 env | Trung thuc ghi NOT_RUN | Khong |
| TV4-P1-D29-LABEL | node=LEADER va node=LOCAL da khac phuc | P1 | TV4 | D29 code/log test | Chay log test | Co |
| TV4-P2-DEMO | Demo log cua user chua co | P2 | TV6/TV4 | Khong co artifact D30 | De NOT_AVAILABLE | Khong |

## Signing
TV4 ban giao co dieu kien:
- Dieu kien: G6 vat ly va Docker/PG lock cua D30 chua xac minh; demo trace fake chua thay TCP that.
- Khong duoc ky "DAT G8" neu G6 chua co evidence.
