# TV5-D26: Raft Election + Recovery — Diễn tập Failover, Mất Quorum 2/5 & Rejoin

## 1. Thông tin Task
- **Mã task:** `TV5-D26`
- **Vai trò:** TV5 (Raft Election + Recovery)
- **Tài liệu đối chiếu:**
  - `docs/specs/04-RAFT.md` (§3 Election/Re-election, §8 Failure modes 4/5, 3/5, 2/5, Partition 3–2, Rejoin, §10 Invariants)
  - `docs/specs/07-TESTING.md` (`TC-AC05A`, `TC-AC05B`, `TC-AC06`, `TC-AC07`, `TC-AC08`, `TC-AC09`)
  - `docs/specs/08-DEPLOYMENT.md` (§6 LAN Runbook, §7 Fault Logging)
- **Bằng chứng kèm theo:** [TV5-D26-result.log](file:///home/nguyenhuu/Hoc Tap/HTPT/railway-distributed-system/artifacts/evidence/D26/TV5-D26-result.log)

---

## 2. Phạm vi kiểm chứng & Ranh giới trung thực
- **Đã chạy thật và PASS (local / JVM / fake TCP v1):**
  1. `NetworkPartitionElectionTest` + `RaftElectionLanTest` + `RejoinTest`: **45/45 PASS** (`Failures: 0, Errors: 0, Skipped: 0`).
  2. `scripts/test-election-lan.py --mode fake`: **PASS** (5 fake TCP v1 endpoints nội bộ đi qua chu trình `5/5 -> 4/5 -> 3/5 -> 2/5 (0 Leader) -> 5/5 restore`, kiểm toán term đơn điệu `5 -> 6 -> 7 -> 9` và tối đa 1 Leader/term).
  3. `scripts/test-election-lan.py --mode replay` trên 3 recorded fixtures dương tính (`4of5`, `3of5-and-2of5`, `partition-3-2-heal`): **3/3 PASS**.
- **Chưa chạy (`NOT_RUN`):**
  - Failover trên **5 laptop vật lý thật + Laptop 6 Monitor (Gate G6)** chưa thực hiện tại bước này; sẽ chạy trực tiếp khi triển khai trên 6 máy vật lý bằng `scripts/test-election-lan.py --mode live --inventory <real-inventory.json>`.

---

## 3. Các bất biến đã kiểm chứng trong D26
1. **Election Safety:** Mỗi term có tối đa 1 Leader (`{5: node-3, 6: node-1, 7: node-4, 9: node-2}`).
2. **Quorum 3/5 (N=5 voters):**
   - `4/5` online (`AC05A`) và `3/5` online (`AC06`): bầu được Leader mới ở term cao hơn, hệ thống tiếp tục phục vụ.
   - `2/5` online (`AC07`): tối đa 2 phiếu `< 3`, **0 Leader** được bầu, không thể bán vé mới.
3. **Partition 3–2 & Heal (`AC08`):** Nhánh thiểu số 2 node không commit; nhánh đa số 3 node bầu Leader mới; khi heal, Leader cũ nhận higher term và hạ vai về Follower.
4. **Node Rejoin & Storage Durability (`AC09`):** Node cũ khởi động lại giữ nguyên `currentTerm`/`votedFor` đã lưu bền vững (không tụt term), đồng bộ log mới nhất và rejoin cụm 5/5.
