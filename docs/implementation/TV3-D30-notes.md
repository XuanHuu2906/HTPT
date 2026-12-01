# TV3-D30 — Tổng duyệt vận hành mạng (Network Operations Dress Rehearsal)

> **Task ID:** `tv3-d30`  
> **Owner:** TV3 (`backend-node/**/networking/**`)  
> **Ngày hoàn thành:** 2026-12-01  
> **Phụ thuộc:** Port/network config đã đóng băng cuối D28 & công cụ kiểm tra D29 (`scripts/check-ports.sh`).

---

## 1. Protocol & Log Checklist (Tổng duyệt vận hành mạng)

| # | Hạng mục kiểm tra | Tiêu chí bắt buộc | Kết quả trên release |
|---|---|---|---|
| 1 | `protocolVersion` & framing | Chỉ chấp nhận `protocolVersion = 1`; frame `[4-byte BE length \|\| UTF-8 JSON]` trong `[1, 1_048_576]` | **PASS** |
| 2 | Trường log mạng bắt buộc | Mỗi giao dịch/lỗi ghi đủ `requestId`, `messageId`, `correlationId`, `nodeId`/`endpoint`, `errorCode`/`outcome` | **PASS** |
| 3 | Phân biệt `messageId` vs `requestId` | Retry đổi `messageId` mới, **giữ nguyên tuyệt đối `requestId`** | **PASS** |
| 4 | Cách ly kênh Client/Peer | Client (`9100`/`9101..9105`) chặn Raft RPC; Peer (`9200`/`9201..9205`) chặn Booking | **PASS** |
| 5 | Quan sát lỗi qua `NetworkObservationSnapshot` | Đếm tách biệt `notLeaderRedirectCount`, `noQuorumCount`, `readUnavailableCount`, `invalidRequestCount`, `internalErrorCount`, `droppedCount` | **PASS** |
| 6 | G8 Physical LAN Failover (6 laptop thật) | Chạy thực tế trên 5 laptop backend + 1 laptop client/monitor trong buổi G8 | **DEFERRED_TO_G8** |

---

## 2. Bảng quan sát Socket & Protocol Errors (6 Client + Failover + Reconnect)

| Pha kịch bản | Hiện tượng quan sát trên Socket / Wire | Mã lỗi / Ngoại lệ | Cách hệ thống xử lý chuẩn |
|---|---|---|---|
| **6 Client gửi vào Follower (`node-2`)** | Follower từ chối ghi trực tiếp, trả `ERROR_RESPONSE` kèm `leaderHint = node-1` | `NOT_LEADER` (`notLeaderRedirectCount >= 6`) | Client giữ nguyên `requestId`, tạo `messageId` mới, chuyển hướng sang `leaderHint` (`1 CONFIRMED`, `5 REJECTED` trên `G05`). |
| **Mất gói response sau xử lý** | Server xử lý xong nhưng `ResponseFilterHook` chặn gói trả về | `SocketTimeoutException` | Client ghi nhận `UNKNOWN`, **không** tự đoán `CONFIRMED`/`REJECTED`, giữ nguyên `requestId`. |
| **Leader cũ dừng (`node-1.stop()`)** | Client thử nối lại tới endpoint Leader cũ | `ConnectException` (`IOException` trước khi gửi) | Client phân loại lỗi trước-gửi, chuyển sang Leader mới (`node-3`). |
| **Reconnect sang Leader mới (`node-3`)** | Client gửi lại cùng `requestId` với `messageId` mới | `BOOK_TICKET_RESPONSE` (`CONFIRMED`) | `correlationId == reqAttempt3.messageId`, không tạo vé trùng, `NetworkObservationSnapshot` ghi nhận đầy đủ. |

---

## 3. Bằng chứng chạy thật (`artifacts/evidence/D30/TV3-D30-result.log`)

- `NetworkDressRehearsalTest`: 6 concurrent clients + follower redirect + packet drop (`SocketTimeoutException`) + leader stop (`ConnectException`) + reconnect (`CONFIRMED`).
- `FiveNodeTcpConsensusIntegrationTest`: 5-node real TCP Raft consensus, leader election, 6-client concurrency, 3/5 failover, 2/5 minority safety, restart catch-up.
- `TcpClusterSmokeTest`, `TcpPacketLossTimeoutIntegrationTest`, `ProtocolV1FreezeCompatibilityTest`, `MessageDispatcherTest`.

> **Lưu ý phạm vi:** Tất cả bài test trên chạy thật qua TCP loopback trên bản code release hiện tại; nghiệm thu **G8 physical LAN failover trên 6 laptop thật** được tách riêng tại mốc G8.
