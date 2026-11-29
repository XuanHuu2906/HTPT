# Hướng dẫn trình bày demo TV4-D29

## 1. Bốn số phải nhìn

- **Term**: số hiệu nhiệm kỳ hiện tại của Node. Election làm term tăng; term không giảm trong cùng một tiến trình Raft.
- **`lastLogIndex`**: vị trí entry cuối cùng có trong log của một Node. Nó có thể lớn hơn `commitIndex` vì các entry chưa đủ quorum vẫn có thể tồn tại.
- **`commitIndex`**: chỉ số log đã được Raft commit theo đa số hợp lệ. Khi tăng, Node có thể áp dụng state machine đến chỉ số này; `commitIndex` không được giảm.
- **`matchIndex/nextIndex`**: Leader lưu `matchIndex` là entry đã được peer ACK lưu bền và lưu `nextIndex` là entry dự kiến gửi tiếp. Sau election mới, peer bắt đầu với `matchIndex=0`; tiến độ được tính lại bằng ACK thật.

## 2. Trình tự failover

1. Đặt cụm ở trạng thái ổn định. Test D29 kịch bản 1 ghi 5 entry, mọi Node đạt `commitIndex=5`, `lastApplied=5` và `lastLogIndex=5`.
2. Trước khi đổi Leader, ghi bảng 5 Node và lưu term, log, commit cùng `matchIndex/nextIndex`.
3. Dừng Leader cũ trong mô hình 5 Node của harness, sau đó gọi `promote("node-2")`.
4. Trong harness, `promote` mô phỏng election bằng cách đổi vai trò và term; đó **không phải election vote thật qua TCP**.
5. Node mới tăng từ term 1 lên term 2, append NO_OP vì còn uncommitted entry hoặc theo đường read barrier hiện có, rồi commit NO_OP/entry current-term đúng rule.
6. Sau D29 kịch bản 2, term mới là 2, `commitIndex=25`, `lastLogIndex=25`, prefix đã commit index 1–24 giữ nguyên; mọi Node thấy cùng payload, term và index.

## 3. Khi mất quorum

- Tập 5 voter luôn có majority là 3 Node, tức 3/5.
- Với 2/5, Leader vẫn có thể ghi entry vào log local, nhưng không có đủ ACK quorum để commit hoặc áp dụng.
- Khi chưa commit, hệ thống không trả `CONFIRMED`.
- Không tự giảm quorum xuống 2/5.
- Khi mạng hồi phục và 3 Node có ACK hợp lệ, `commitIndex` tiến đến entry mới; entry term cũ được commit gián tiếp sau một entry current-term được commit.
- Test D29 kịch bản 4 đo được: commit trước mất quorum là 24, entry mới tại index 25 vẫn trong log Leader, commit/áp dụng vẫn đứng ở 24; sau hồi phục, commit/áp dụng cùng tiến đúng 25.

## 4. Sáu câu hỏi và câu trả lời

1. **Tại sao 3/5 là majority?** Vì 3 là số nhỏ nhất lớn hơn nửa của 5.
2. **Entry chưa commit của Leader cũ đi đâu?** Entry tại suffix chưa commit bị so khớp lại và thay bằng log của Leader hợp lệ sau rejoin. D29 kịch bản 3: stale index 3 có ở Leader cô lập nhưng chỉ 1/5 giữ nó; sau rejoin, cả 5 log tiến đến index 3 với entry mới.
3. **Rollback suffix có mất committed prefix không?** Không. D29 kịch bản 3 xác nhận prefix đã commit giữ nguyên index/payload trên mọi Node.
4. **Crash giữa chừng thì sao?** `term/vote/log` bền vững, `commitIndex` là dữ liệu volatile. Restart xây lại commit floor và replay từ durable checkpoint; test D29 kịch bản 5 replay index 2 đúng một lần.
5. **Tại sao follower không dùng `lastLogIndex` làm commit?** Follower có thể chứa suffix chưa commit hoặc lệch Leader. Chỉ commitIndex do Leader nhận từ `leaderCommit` và quorum xác nhận mới được dùng.
6. **Split-brain có xảy ra không?** Trong `PartitionReplicationTest`, kịch bản 3–2 không ghi nhận hai Leader cùng term cùng commit lệnh. Nhóm 2/5 không được commit lệnh mới; nhóm 3/5 mới có thể commit khi Raft điều kiện hợp lệ. Đây là kết quả của fake network/harness, chưa phải chứng minh TCP mạng thật hoặc 5 laptop.

## 5. Các nội dung không được nói

- Chưa có G6 vật lý hoặc demo 5 laptop thực.
- Harness fake network không thay thế TCP, PostgreSQL thật hoặc process kill.
- Không tuyên bố exactly-once ngoài phạm vi test.
- Không tuyên bố đã PASS G6, G8 hoặc hệ thống vật lý nếu chưa có evidence chạy.
