# TV3-D29 — Kiểm tra trước Demo (Pre-Demo Check & Connection Reset Runbook)

> **Task ID:** `tv3-d29`  
> **Owner:** TV3 (`scripts/check-ports.sh`, `backend-node/**/networking/**`)  
> **Ngày hoàn thành:** 2026-11-29  
> **Tiêu chí đạt:** Có thể kiểm tra kết nối 6 máy trong **3 bước** mà **không cần sửa code**.

---

## 1. Quy trình 3 bước test kết nối 6 máy (Không cần sửa code)

Chuẩn bị file `.env` cục bộ trên từng máy (không commit mật khẩu vào Git) theo `docker/lan.yml`:
- `NODE_ID=node-1` .. `node-5` (riêng Laptop 6 là Client/Monitor, không phải voter)
- `LAN_IP=<IP_LAN_THẬT_CỦA_MÁY>`
- `NODE_PEERS=node-1@<IP1>:9200,node-2@<IP2>:9200,node-3@<IP3>:9200,node-4@<IP4>:9200,node-5@<IP5>:9200`

### Bước 1 — Kiểm tra máy cục bộ & Docker port binding (trên từng Laptop 1–5)
```bash
./scripts/check-ports.sh --mode local --env-file <local.env>
```
- Xác nhận `docker/lan.yml` bind `0.0.0.0:9100` & `0.0.0.0:9200` và publish `${LAN_IP}:9100:9100/tcp`, `${LAN_IP}:9200:9200/tcp`.
- Xác nhận cổng `9100` (Client/Monitor) và `9200` (Raft Peer) đang mở và nhận kết nối.

### Bước 2 — Thăm dò chéo 6 máy qua mạng LAN (từ Laptop 6 hoặc bất kỳ máy nào)
```bash
./scripts/check-ports.sh --mode mesh --env-file <local.env>
# Hoặc truyền trực tiếp không cần tạo file:
./scripts/check-ports.sh --mode mesh --peers "node-1@<IP1>:9200,node-2@<IP2>:9200,node-3@<IP3>:9200,node-4@<IP4>:9200,node-5@<IP5>:9200"
```
- Kiểm tra thông suốt TCP từ Laptop 6 tới cả **5/5 Client port (`9100`)** và giữa 5 Node trên **5/5 Peer port (`9200`)**.
- Script tự từ chối xác nhận LAN thật nếu còn IP placeholder (`192.168.10.11..15`, `192.168.1.101..105`).

### Bước 3 — Xác minh `NODE_STATUS` thực tế trên Laptop 6 (trước khi bấm đặt vé demo)
- Mở Desktop Monitor / chạy `scripts/collect-node-status.ps1` trỏ tới 5 endpoint `<IP1..IP5>:9100` (không sửa code).
- Kiểm tra đủ 5/5 node trả `NODE_STATUS_RESPONSE`, đúng **1 `LEADER`**, 4 `FOLLOWER`, `storageHealthy=true`, và 10 ghế `G01..G10` sẵn sàng.

*(Chế độ tự kiểm tra offline trước khi lên phòng demo: `./scripts/check-ports.sh --mode self-test`; chế độ dev 1 máy: `./scripts/check-ports.sh --mode dev`.)*

---

## 2. Checklist Firewall / Ports & Docker Binding

| Hạng mục | Yêu cầu chuẩn (`SPEC-08 §3` & `docker/lan.yml`) | Trạng thái kiểm tra |
|---|---|---|
| Port Client/Monitor `9100/tcp` | Mở inbound trên Laptop 1–5 (cho phép Laptop 6 & nội bộ LAN kết nối) | Kiểm qua `check-ports.sh` |
| Port Raft Peer `9200/tcp` | Mở inbound trên Laptop 1–5, **chỉ giới hạn cho 5 IP voter** (Laptop 6 không mở `9200`) | Kiểm qua `check-ports.sh` |
| Port PostgreSQL `5432/tcp` | Cô lập trong Docker network `database` (`internal: true`), **không** publish ra LAN | Xác nhận trong `docker/lan.yml` |
| Docker Backend Bind | `NODE_CLIENT_BIND=0.0.0.0:9100`, `NODE_PEER_BIND=0.0.0.0:9200` | Xác nhận trong `docker/lan.yml` |
| Docker Advertise & Publish | `${LAN_IP}:9100:9100/tcp` và `${LAN_IP}:9200:9200/tcp` khớp `NODE_PEERS` | Xác nhận bởi `check-ports.sh` |
| Firewall Windows/Linux | Tắt hoặc tạo Inbound Allow rule TCP `9100, 9200` trên profile Private/Domain | Checklist thủ công trước G6 |

---

## 3. Phương án mạng dự phòng (Network Backup)

Khi Wi-Fi trường/phòng lab bật **AP/Client Isolation** (các laptop thấy internet nhưng ping/TCP lẫn nhau bị chặn) hoặc mất ổn định:
1. Kích hoạt **1 Router Wi-Fi di động / Mobile Hotspot** riêng cho 6 laptop (tắt Client Isolation).
2. Đo lại IPv4 mới trên 5 laptop (`ip a` / `ipconfig`), cập nhật **duy nhất** `LAN_IP` và `NODE_PEERS` trong `<local.env>` của từng máy (không sửa code, không build lại ảnh Docker).
3. Restart container backend với file env mới:
   ```bash
   docker compose --env-file <local.env> -f docker/lan.yml up -d
   ```
4. Chạy lại Bước 1 & Bước 2 của `./scripts/check-ports.sh` để xác nhận thông suốt 5/5 node.

---

## 4. Hướng dẫn Reset kết nối an toàn (Connection Reset Runbook)

1. **Khi Client bị nghẽn / stale `leaderHint` / đổi Leader:**
   - Không tạo `requestId` mới cho giao dịch đang `UNKNOWN`; tra cứu `GET_REQUEST_RESULT(requestId)` hoặc nhấn retry giữ nguyên `requestId`.
   - Nếu socket client bị kẹt ở half-open: đóng và mở lại kết nối TCP tới endpoint Leader mới (hoặc reload danh bạ endpoint trên Laptop 6).
2. **Khi một Node mất kết nối Peer hoặc cần khởi động lại sạch socket:**
   - Chỉ restart container backend trên đúng máy đó (giữ nguyên volume PostgreSQL & Raft log):
     ```bash
     docker compose --env-file <local.env> -f docker/lan.yml restart backend
     ```
   - **TUYỆT ĐỐI KHÔNG** chạy `docker compose down -v` trên một node đơn lẻ đang tham gia cluster (sẽ làm mất log đã commit và phá vỡ bất biến Raft).
3. **Khi đổi mạng / reset toàn cụm có chủ đích (chỉ thực hiện đồng bộ cả 5 máy):**
   - Dừng cả 5 node → đồng bộ `NODE_PEERS` mới → khởi động lại đồng bộ hoặc reset toàn cụm theo quy trình `SPEC-08 §5` khi có xác nhận nhóm.

---

## 5. Bằng chứng kiểm thử (`artifacts/evidence/D29/TV3-D29-result.log`)

- `chmod +x scripts/check-ports.sh && bash scripts/check-ports.sh --mode self-test`
- `mvn -B -ntp -o -Daether.syncContext.named.factory=noop -pl backend-node -Dtest=PreDemoCheckScriptTest,ProtocolV1FreezeCompatibilityTest,MessageDispatcherTest test`
