# TÀI LIỆU BÀN GIAO DESKTOP CLIENT (CLIENT HANDOVER)

> **Dự án:** Hệ thống Bán Vé Tàu Cao Tốc Phân Tán SE-001 — Nhóm 6  
> **Thành viên phụ trách:** TV1 (Khoa — Desktop Client JavaFX, package `vn.nhom6.railway.client`)  
> **Mã nhiệm vụ:** TV1-D30 (Bàn giao tài liệu chạy / ảnh / kiểm thử Client — tham gia G8 riêng)  
> **Người nhận bàn giao:** Trưởng nhóm & TV6 (Kiểm thử tích hợp & Điều phối Demo G8)  
> **Thời điểm lập tài liệu:** 2026-11-30 22:05:00 +07:00

---

## 1. TÓM TẮT VÀ PHẠM VI

Tài liệu này tổng hợp toàn bộ hiện trạng bàn giao của phân hệ **Desktop Client JavaFX**, phục vụ công tác nghiệm thu mốc đóng băng D30 và chuẩn bị cho buổi diễn tập tổng duyệt G8 của Nhóm 6.

* **Bản chất phân hệ:** Ứng dụng Desktop chạy trên máy tính khách (Client), kết nối trực tiếp vào cụm 5 Node backend thông qua giao thức mạng TCP Socket thuần (nhị phân length-prefixed + JSON framing theo SPEC-03).
* **Cam kết kiến trúc cốt lõi (AGENTS.md):**
  * TUYỆT ĐỐI KHÔNG dùng web browser, REST/HTTP API, Spring Web, WebSocket hay JDBC trực tiếp từ Client xuống PostgreSQL.
  * Bản phân phối release candidate được kích hoạt cờ `-Drelease.mode=true` và `-Dclient.mode=socket`, loại bỏ hoàn toàn mã nguồn giả lập (`MockBookingClient`, `FakeNodeServer`, fixtures) khỏi luồng nghiệp vụ.
* **Tuyên bố trung thực hiện trạng (Truthfulness Statement):**
  * Phân hệ Client đã hoàn thành 100% các yêu cầu cục bộ (giao diện, quản lý kết nối TCP, journaling chống mất dữ liệu, xử lý retry/redirect theo đúng SPEC-03, và kiểm thử hồi quy 353 test cases).
  * Toàn bộ các kiểm thử trước D30 chạy trên lớp **FIXTURE** và **RECORDED-TRACE** (bằng chứng mô phỏng theo hợp đồng wire DTO).
  * Các tính năng phân tán xuyên suốt 5 laptop LAN (đồng thuận Raft đa máy, bầu cử Leader khi rút dây mạng thật, chia cắt mạng 2/5, và chịu lỗi thật) thuộc về mốc tổng duyệt **G8 chung** do TV6 điều phối, **KHÔNG ĐƯỢC TUYÊN BỐ ĐÃ PASS** trong phạm vi D30 của TV1.

---

## 2. PHIÊN BẢN VÀ NGUỒN BÀN GIAO

* **Tag Release Candidate Frontend:** `desktop-client-rc2-d28`
* **Mốc đóng băng release G7 chung:** `G7 CHƯA CÓ TAG` (Đang chờ TV6 và Trưởng nhóm gắn tag sau khi hợp nhất toàn bộ nhánh TV1–TV5).
* **Commit Baseline:** `c662f21` (nhánh `feature/UI`)
* **Gói cài đặt độc lập (TV1-D29):**
  * Tệp lưu trữ cục bộ: `dist/railway-client-1.0.0-rc1-win64.zip`
  * Dung lượng tệp: `66,860,505` bytes (~63.7 MB)
  * Mã băm SHA256 ZIP: `9b443e102f03cb0c008d782c85eb6ff4c95543bba8f9444b24de5222c0cc2d7b`
  * Tệp thực thi launcher: `dist/railway-client/railway-client.exe`
  * Mã băm SHA256 EXE: `c177a771ae32b21d654342f4f330eab5b0080057b8d00cacc8a64074691c45fe`
  * Runtime nhúng kèm: Java 21 LTS HotSpot JVM (Adoptium 21.0.13), không yêu cầu cài đặt Java trên máy đích.
* **Lệnh kiểm tra toàn vẹn gói phát hành (Verify):**
  ```powershell
  powershell -ExecutionPolicy Bypass -File .\scripts\package-client.ps1 -Action Verify
  ```

---

## 3. CÁCH CHẠY NHANH VÀ CẤU HÌNH ENDPOINT NGOÀI

Hướng dẫn chi tiết từng bước được trình bày tại [client-runbook.md](file:///d:/HTPT/docs/implementation/client-runbook.md). Dưới đây là tóm tắt thao tác vận hành nhanh:

### 3.1. Các bước khởi chạy nhanh
1. Giải nén gói `dist/railway-client-1.0.0-rc1-win64.zip` vào thư mục bất kỳ.
2. Hiệu chỉnh tệp cấu hình endpoint bên cạnh ứng dụng tại `dist/railway-client/config/client.properties`.
3. Nhấp đúp vào `dist/railway-client/railway-client.exe` (hoặc chạy từ dòng lệnh PowerShell/CMD).

### 3.2. Thứ tự ưu tiên nạp cấu hình (SPEC-08 §3 & D16)
1. **Tham số dòng lệnh System Properties:** `-Dclient.config=<đường dẫn>` hoặc `-Dcluster.profile=...`.
2. **Biến môi trường:** `CLIENT_CONFIG` hoặc `CLUSTER_PROFILE`.
3. **Tệp cấu hình bên cạnh ứng dụng:** Tệp `dist/railway-client/config/client.properties` nằm cùng thư mục `config/` bên cạnh tệp `railway-client.exe`.
4. **Classpath mặc định:** Cấu hình đóng gói sẵn bên trong tệp JAR.

### 3.3. Ví dụ cấu hình cho Mạng LAN 6 Laptop (Hồ sơ LAN)
Mở tệp `dist/railway-client/config/client.properties` và cập nhật danh sách IP từ bảng kiểm kê (inventory) của TV6:
```properties
cluster.profile=lan
client.mode=socket
client.selectionStrategy=ROUND_ROBIN

lan.cluster.nodes=node-1,node-2,node-3,node-4,node-5
lan.node.node-1.client.host=192.168.1.101
lan.node.node-1.client.port=9100
lan.node.node-2.client.host=192.168.1.102
lan.node.node-2.client.port=9100
lan.node.node-3.client.host=192.168.1.103
lan.node.node-3.client.port=9100
lan.node.node-4.client.host=192.168.1.104
lan.node.node-4.client.port=9100
lan.node.node-5.client.host=192.168.1.105
lan.node.node-5.client.port=9100
```
*Lưu ý:* Các địa chỉ `192.168.1.101..105` là địa chỉ mẫu; TV6 sẽ điền IP thật của từng laptop voter vào tệp cục bộ trên máy chạy demo mà **không commit IP thật vào kho mã nguồn Git**.

---

## 4. KIẾN TRÚC VÀ BẤT BIẾN CLIENT

### 4.1. Sơ đồ các lớp thành phần
```text
[JavaFX GUI Layer] 
       │  (Platform.runLater / Observable Properties)
[ViewModel Layer] (BookingViewModel, SeatViewModel, TicketViewModel)
       │
[Adapter & Mapping Layer] (BookingClientReadAdapter, ErrorPresentationMapper)
       │
[Network & Storage Decorators]
       ├── JournalingBookingClient (Ghi bền vững requestId + payload xuống đĩa trước khi gửi TCP)
       │         └── PersistentPendingJournal (File append-only %LOCALAPPDATA%\railway-client\journal)
       ├── LeaderAwareBookingClient (Duy trì định tuyến, tự phát hiện NOT_LEADER, redirect theo leaderHint)
       └── SocketBookingClient (Mở kết nối TCP Socket thuần, framing độ dài 4 byte + JSON payload)
```

### 4.2. Luồng thực thi một giao dịch đặt vé (BOOK_TICKET)
1. **Khởi tạo:** Client sinh ngẫu nhiên một mã `requestId` duy nhất (UUID v4 chuẩn).
2. **Ghi bền vững (Write-Ahead Journaling):** `JournalingBookingClient` ghi bản ghi trạng thái `PREPARED` (chứa `requestId`, `cmd=BOOK_TICKET`, payload JSON và mã CRC32) xuống tệp nhật ký cục bộ, gọi `FileChannel.force(true)` để xả sạch cache hệ điều hành trước khi chạm vào card mạng.
3. **Gửi TCP Socket:** Chuyển trạng thái bản ghi thành `SENT_UNRESOLVED`. Mở socket tới Node mục tiêu (ưu tiên Leader đã nhớ hoặc theo chiến lược Round Robin), gửi `BOOK_TICKET_REQUEST`.
4. **Xử lý phản hồi:**
   * Nhận `BOOK_TICKET_RESPONSE` với kết quả `CONFIRMED`: Đánh dấu vé thành công, giải phóng bản ghi trong journal, hiển thị vé màu xanh lá.
   * Nhận kết quả `REJECTED`: Ghế đã có chủ hoặc không hợp lệ, giải phóng journal, hiển thị thông báo từ chối màu đỏ.
   * Nhận `NOT_LEADER`: Cập nhật `leaderHint` và tự động chuyển hướng tối đa 3 lần tới đúng Leader.
   * **Mất kết nối / Timeout sau khi đã gửi byte đầu tiên:** Tuyệt đối KHÔNG báo thất bại, chuyển trạng thái UI sang `UNKNOWN` (chờ xác minh), giữ nguyên bản ghi trong journal để tiến hành tra cứu `GET_REQUEST_RESULT` với cùng `requestId`.

### 4.3. Các bất biến Client bắt buộc (Client Invariants)
1. **Bất biến RequestId:** `requestId` và payload nghiệp vụ là bất biến tuyệt đối qua mọi lần retry/redirect/failover/reconnect.
2. **Không tự quyết định kết quả:** Client chỉ hiển thị `CONFIRMED` hoặc `REJECTED` khi nhận được gói tin phản hồi cấu trúc hợp lệ cho đúng `requestId` đó từ cụm. Redirect, hint hay việc ghế đổi màu trên sơ đồ không phải là bằng chứng xác nhận.
3. **Phân biệt rạch ròi trạng thái lỗi:**
   * Mất kết nối trước khi gửi socket: `FAILED_NOT_SENT` (an toàn để thử lại ngay).
   * Mất kết nối sau khi đã gửi: `UNKNOWN` (bắt buộc tra cứu trạng thái, không tự ý gửi thêm lệnh đặt mới).
4. **Đọc ghế chưa xác minh:** Khi chưa có read barrier xác thực từ Leader Raft, dữ liệu sơ đồ ghế hiển thị kèm thông báo "Dữ liệu ghế đọc từ Node cục bộ (chưa xác minh qua Raft commit)".
5. **Không hardcode:** Tuyệt đối không hardcode Leader, địa chỉ IP, cổng hay tên container Docker trong mã nguồn Java.

---

## 5. HƯỚNG DẪN TRÌNH BÀY DEMO (DÀNH CHO NGƯỜI THUYẾT TRÌNH)

### 5.1. Bảng giải nghĩa trạng thái trên giao diện
| Nhãn trên UI | Màu sắc | Ý nghĩa kỹ thuật phân tán | Hành động tiếp theo |
|---|---|---|---|
| **ĐANG XỬ LÝ (SUBMITTING)** | Vàng cam | Lệnh đặt vé đã ghi journal cục bộ và đang gửi qua TCP Socket tới Leader. | Chờ phản hồi từ cụm. |
| **ĐÃ XÁC NHẬN (CONFIRMED)** | Xanh lá | Yêu cầu đã được Raft quorum 3/5 commit và apply thành công vào DB của Leader. | Hoàn tất giao dịch, in vé. |
| **BỊ TỪ CHỐI (REJECTED)** | Đỏ | Yêu cầu bị Leader từ chối (do ghế đã có người mua trước hoặc chuyến tàu không hợp lệ). | Chọn ghế khác. |
| **CHỜ XÁC MINH (UNKNOWN)** | Vàng cảnh báo | Mất kết nối hoặc timeout sau khi đã gửi lệnh. Không rõ cụm đã kịp commit hay chưa. | Bấm nút "Tra cứu lại" với cùng `requestId`. |
| **CHƯA GỬI (FAILED_NOT_SENT)** | Xám | Không mở được socket tới bất kỳ Node nào trước khi gửi byte dữ liệu đầu tiên. | Kiểm tra dây mạng/cụm và gửi lại. |
| **MẤT ĐỒNG THUẬN (NO_QUORUM)** | Tím / Đỏ thẫm | Cụm chỉ còn 2/5 Node hoạt động, không thể đạt đa số 3/5 để bầu Leader hay commit ghi. | Chờ phục hồi Node để cụm đạt quorum. |

### 5.2. Các câu hỏi thường gặp của Giảng viên / Hội đồng (FAQ)
* **Hỏi:** *Tại sao khi Client bị timeout không tự động gửi lại lệnh đặt vé ngay lập tức mà lại chuyển sang trạng thái UNKNOWN?*  
  **Trả lời:** Vì trong hệ thống phân tán, timeout mạng có thể xảy ra khi gói tin yêu cầu đã đến Leader và đang được ghi vào log Raft nhưng phản hồi bị nghẽn trên đường về. Nếu Client tự gửi lại một lệnh mới với requestId mới, hệ thống có thể tạo ra 2 vé hoặc gây tranh chấp kép. Trạng thái `UNKNOWN` bảo vệ tính toàn vẹn dữ liệu bằng cách buộc Client tra cứu lại trạng thái của chính `requestId` cũ.
* **Hỏi:** *Làm thế nào Client biết Node nào là Leader khi khởi động?*  
  **Trả lời:** Client không hardcode Leader. Khi khởi động, Client chọn một Node ngẫu nhiên hoặc theo Round-Robin. Nếu Node đó là Follower, nó sẽ trả lời mã `NOT_LEADER` kèm `leaderHint` chỉ đích danh địa chỉ của Leader hiện tại. Client tự động chuyển hướng sang địa chỉ đó.
* **Hỏi:** *Dữ liệu hiển thị trên màn hình có thể là dữ liệu giả (Mock) không?*  
  **Trả lời:** Hoàn toàn không. Bản release đã loại bỏ 100% các lớp Mock khỏi luồng biên dịch; thanh trạng thái phía dưới giao diện luôn hiển thị nguồn dữ liệu `REAL / TCP SOCKET`. Nếu cấu hình sai cổng hoặc IP, ứng dụng sẽ kích hoạt màn hình lỗi cấu hình (fail-fast) chứ không bao giờ tự động nhảy sang dữ liệu giả.

### 5.3. Những điều TUYỆT ĐỐI KHÔNG ĐƯỢC NÓI khi demo
1. **KHÔNG** nói "vé đã đặt thành công" hoặc "vé đã bị hủy" khi giao diện đang ở trạng thái `UNKNOWN`.
2. **KHÔNG** tuyên bố cụm Raft hay mạng LAN đã chạy hoàn hảo khi đang chạy kiểm thử trên máy đơn hoặc bằng dữ liệu mô phỏng.
3. **KHÔNG** tự ý đổ lỗi cho mạng nếu Client hiển thị màn hình đỏ báo lỗi cấu hình (cần kiểm tra lại tệp `client.properties`).

---

## 6. PHẦN CLIENT TRONG KỊCH BẢN TỔNG DUYỆT G8

Kịch bản phối hợp giữa Client và Cụm 5 Node trong buổi diễn tập G8 (phù hợp với quy trình điều phối của TV6):

```text
[Bước G8-1: Khởi động hệ thống]
  └─ TV6 khởi động cụm 5 voter -> TV1 mở 6 Client -> Client kết nối và nhận diện Leader qua PING/STATUS.

[Bước G8-2: Đặt vé cơ bản]
  └─ Client 1 đặt ghế G02 -> Nhận CONFIRMED sau khi Raft commit 3/5 -> Sơ đồ ghế cập nhật màu đỏ.

[Bước G8-3: Tranh chấp đồng thời (Concurrency Contention)]
  └─ 6 Client đồng loạt nhấn đặt cùng ghế G05:
       ├─ Đúng 1 Client nhận CONFIRMED (ghế G05).
       └─ 5 Client còn lại nhận REJECTED (ghế đã được bán) với mã SEAT_ALREADY_BOOKED.

[Bước G8-4: Phân rã mạng & Bầu cử Leader mới]
  └─ TV5 ngắt kết nối Leader hiện tại (còn 4/5 Node):
       ├─ Client gửi lệnh bị mất kết nối -> Chuyển sang UNKNOWN / "Đang tìm Leader...".
       ├─ Cụm bầu Leader mới -> Client tự động nhận leaderHint mới và phục hồi kết nối.

[Bước G8-5: Mất đa số (Network Partition 2/5)]
  └─ TV5 ngắt thêm 2 Node (chỉ còn 2/5 Node hoạt động):
       └─ Client gửi lệnh đặt vé nhận phản hồi NO_QUORUM -> UI hiển thị cảnh báo không đủ túc số.

[Bước G8-6: Phục hồi cụm (Cluster Recovery)]
  └─ Bật lại các Node bị ngắt -> Cụm tái lập quorum 3/5 -> Client tra cứu lại và hoàn tất giao dịch.
```

> [!IMPORTANT]
> * Phân hệ Desktop Client **TUYỆT ĐỐI KHÔNG** tự ý can thiệp vào tiến trình tắt/bật Node, không chạy lệnh Docker hay reset cơ sở dữ liệu. Mọi tác vụ gây lỗi (fault injection) hoàn toàn do TV5 và TV6 đảm nhiệm.
> * Trong suốt thời gian diễn tập G8, **KHÔNG** chạy các test hồi quy tự động có ghi dữ liệu để tránh làm sai lệch trạng thái ghế demo (G02 và G05).

---

## 7. CHUẨN BỊ MÁY TÍNH VÀ VỆ SINH SAU DEMO

1. **Chuẩn bị trước buổi diễn tập:**
   * Tải tệp `dist/railway-client-1.0.0-rc1-win64.zip` về máy tính của từng thành viên đóng vai trò Client.
   * Giải nén và mở tệp `dist/railway-client/config/client.properties`.
   * Cập nhật địa chỉ IP của 5 laptop backend theo bảng IP được TV6 phát trực tiếp tại phòng lab.
   * Thử nghiệm kết nối chỉ-đọc bằng cách khởi động ứng dụng và quan sát thanh trạng thái dưới cùng chuyển sang màu xanh (kết nối thành công).
2. **Vệ sinh sau buổi demo (Data Hygiene):**
   * Sau khi hoàn thành buổi bảo vệ, chạy lệnh PowerShell sau trên máy khách để xóa toàn bộ lịch sử giao dịch và khóa journal cục bộ:
     ```powershell
     Remove-Item -Recurse -Force "$env:LOCALAPPDATA\railway-client\journal"
     ```

---

## 8. CHỈ MỤC BẰNG CHỨNG PHÂN HỆ CLIENT (D01 – D29)

Toàn bộ các tệp nhật ký, mã nguồn, tệp CSV và ảnh chụp màn hình được lập chỉ mục đầy đủ trong [TV1-D30-manifest.csv](file:///d:/HTPT/artifacts/evidence/D30/TV1-D30-manifest.csv). Dưới đây là bảng tổng hợp các mốc kiểm thử chính:

| Mã Task | Tệp Bằng Chứng Chính | Trạng Thái Ghi Nhận | Nguồn Dữ Liệu | Ghi Chú Kỹ Thuật |
|---|---|---|---|---|
| **TV1-D01** | `artifacts/evidence/D01/TV1-D01-javafx-running.png` | PASS | FAKE | Khởi tạo khung ứng dụng JavaFX Desktop |
| **TV1-D02** | `artifacts/evidence/D02/TV1-D02-seat-grid-empty.png` | PASS | FAKE | Dựng sơ đồ 10 ghế G01–G10 bằng CSS |
| **TV1-D04** | `artifacts/evidence/D04/TV1-D04-mock-change.png` | PASS | FAKE | Mô phỏng 4 trạng thái ghế trên giao diện |
| **TV1-D06** | `artifacts/evidence/D06/TV1-D06-ticket-list.png` | PASS | FAKE | Giao diện danh sách vé và hộp thoại hủy vé |
| **TV1-D08** | `artifacts/evidence/D08/TV1-D08-result.log` | PASS | FAKE | Kiểm thử hồi quy giao diện tuần 1 |
| **TV1-D11** | `artifacts/evidence/D11/TV1-D11-result.log` | PASS | RECORDED-TRACE | Tích hợp TCP client và phản hồi Leader hint |
| **TV1-D14** | `artifacts/evidence/D14/TV1-D14-result.log` | PASS | FIXTURE | Hoàn thành PersistentPendingJournal append-only |
| **TV1-D16** | `artifacts/evidence/D16/TV1-D16-result.log` | PASS | RECORDED-TRACE | Nạp cấu hình ngoài và chuyển đổi profile dev/lan |
| **TV1-D17** | `artifacts/evidence/D17/TV1-D17-result.log` | PASS | RECORDED-TRACE | Kiểm thử trọn vẹn luồng gửi vé và xác nhận |
| **TV1-D19** | `artifacts/evidence/D19/TV1-D19-result.log` | PASS | RECORDED-TRACE | Ma trận lỗi mạng và mã lỗi SPEC-03 |
| **TV1-D22** | `artifacts/evidence/D22/TV1-D22-requestid-trace.csv` | PASS | RECORDED-TRACE | Bất biến requestId qua retry và failover |
| **TV1-D24** | `artifacts/evidence/D24/TV1-D24-lookup-trace.csv` | PASS | RECORDED-TRACE | Tra cứu trạng thái vé bằng requestId (History BLOCKED) |
| **TV1-D25** | `artifacts/evidence/D25/TV1-D25-cancel-real-trace.csv` | PASS | FIXTURE | Luồng hủy vé trên trace; LAN chờ ghép cụm |
| **TV1-D27** | `artifacts/evidence/D27/TV1-D27-result.log` | PASS | FIXTURE | Khảo sát hồi quy toàn diện trước đóng băng |
| **TV1-D28** | `artifacts/evidence/D28/TV1-D28-result.log` | PASS | FIXTURE | Đóng băng Frontend RC, loại bỏ 100% Mock |
| **TV1-D29** | `artifacts/evidence/D29/TV1-D29-result.log` | PASS | REAL | Đóng gói jpackage app-image kèm Java 21 runtime |

### 8.1. Danh mục lỗi đã xử lý (Bug Lists)
* [TV1-D08-bug-list.md](file:///d:/HTPT/artifacts/evidence/D08/TV1-D08-bug-list.md): Sửa các lỗi lệch layout ban đầu.
* [TV1-D27-bug-list.md](file:///d:/HTPT/artifacts/evidence/D27/TV1-D27-bug-list.md): Khắc phục 2 lỗi P1 về hiển thị và nạp cấu hình.
* [TV1-D28-fix-list.md](file:///d:/HTPT/artifacts/evidence/D28/TV1-D28-fix-list.md): Xử lý triệt để lỗi rò rỉ dữ liệu Mock trong adapter và lỗi deadlock headless trên CI Linux (`BUG-D28-03`).

### 8.2. Ma trận mã lỗi chuẩn hóa
* [TV1-D19-errorcode-matrix.md](file:///d:/HTPT/artifacts/evidence/D19/TV1-D19-errorcode-matrix.md): Bảng quy chiếu chi tiết từ mã lỗi SPEC-03 sang phản ứng của giao diện Client.

---

## 9. TRẠNG THÁI TRUNG THỰC THEO THÀNH PHẦN NGHIỆP VỤ

| Thành phần / Tính năng | Trạng thái thực | Nguồn dữ liệu | Lý do kỹ thuật & Trách nhiệm phối hợp |
|---|---|---|---|
| **Đặt vé (BOOK_TICKET)** | **PASS** | FIXTURE / TRACE | Đã kiểm thử đầy đủ qua trace replay; kiểm thử cụm 5 máy thật thuộc về G8. |
| **Tra cứu vé (GET_REQUEST_RESULT)** | **PASS** | FIXTURE / TRACE | Tra cứu chuẩn xác theo `requestId` khi gặp timeout. |
| **Xem lịch sử vé (GET_TICKET_HISTORY)** | **BLOCKED (P1)** | KHÔNG CÓ | Backend chưa triển khai API tra cứu lịch sử; UI đã khóa nút này an toàn. |
| **Hủy vé thật (CANCEL_TICKET)** | **PASS_RESPONSE_ONLY** | FIXTURE | Client đã hỗ trợ đầy đủ luồng hủy; phụ thuộc logic hoàn vé của TV2 trên DB thật. |
| **Bảo vệ đọc nhất quán (Read Barrier)** | **NOT_RUN** | KHÔNG CÓ | Cụm hiện tại trả ghế từ bộ nhớ Node cục bộ; chờ TV4 hoàn thiện Read Index. |
| **Đóng gói nhị phân độc lập** | **PASS** | REAL | Gói ZIP và EXE chạy độc lập trên Windows không cần cài Java. |
| **Cài thử trên máy Windows thứ hai** | **BLOCKED** | KHÔNG CÓ | Không có máy thứ hai trong phiên làm việc; TV6 sẽ thử nghiệm khi ráp lab. |
| **Chịu lỗi mạng LAN 5 laptop** | **CHƯA DIỄN RA** | KHÔNG CÓ | Thuộc mốc tổng duyệt G8 của cả nhóm. |

---

## 10. CÁC VẤN ĐỀ CÒN TỒN TẠI (KNOWN ISSUES / BACKLOG)

1. **Lịch sử vé chưa hỗ trợ:** Nút "Lịch sử đặt vé" hiển thị hộp thoại thông báo tính năng đang bảo trì (do Backend chưa hỗ trợ bản tin `GET_TICKET_HISTORY_REQUEST`).
2. **Cảnh báo tính nhất quán khi đọc ghế:** Vì cụm chưa hỗ trợ Read Barrier Raft đầy đủ, sơ đồ ghế luôn hiển thị nhãn cảnh báo "chưa xác minh qua Raft commit" để đảm bảo tính trung thực học thuật.
3. **Phụ thuộc WiX Toolset:** Trên các máy thiếu bộ công cụ WiX Toolset, việc tạo bộ cài đặt `.msi` tự động không khả dụng; gói phát hành chính thức sử dụng định dạng `app-image` nén trong file ZIP (chạy trực tiếp không cần cài đặt).

---

## 11. QUY TẮC ĐÓNG BĂNG VÀ QUY TRÌNH XỬ LÝ LỖI P0

1. **Quy tắc đóng băng (Code Freeze):** Sau mốc D28, toàn bộ mã nguồn phân hệ Desktop Client được đóng băng. Tuyệt đối không thêm tính năng mới, không cấu trúc lại mã (refactor).
2. **Quy trình khi phát hiện lỗi nghiêm trọng (P0):**
   * Nếu phát hiện lỗi P0 làm treo ứng dụng hoặc sai lệch dữ liệu vé:
     1. Dừng ngay kịch bản kiểm thử liên quan.
     2. Ghi nhận chi tiết vào nhật ký lỗi.
     3. Thực hiện sửa đổi tối thiểu (minimal fix) trong phạm vi `desktop-client/**`.
     4. Chạy kiểm thử hồi quy xác nhận lỗi đã hết và không phát sinh lỗi mới.
     5. Tạo tag Release Candidate tiếp theo (ví dụ: `desktop-client-rc3-d30`).
     6. Thông báo cho TV6 để đóng gói lại tệp phân phối.
3. **Cách hoàn nguyên về bản RC trước:** Trong trường hợp bản sửa lỗi không đạt yêu cầu, sử dụng lệnh `git checkout desktop-client-rc2-d28` để quay về trạng thái ổn định đã được nghiệm thu.

---

## 12. KẾT QUẢ TỔNG DUYỆT G8

> **Trạng thái:** **CHƯA DIỄN RA — điền sau G8, chỉ ghi quan sát thật, kèm thời điểm và người xác nhận.**

Mục này sẽ được cập nhật trực tiếp trong phiên tổng duyệt G8 của Nhóm 6, ghi nhận:
* Thời gian diễn ra buổi demo (UTC / giờ địa phương).
* Các hiện tượng quan sát được trên màn hình 6 Client.
* Bằng chứng thời gian thực (`ui-timeline.csv`) và hình ảnh chụp được trong buổi demo.
* Chữ ký xác nhận kết quả của Trưởng nhóm và TV6.

---

## 13. BIÊN BẢN BÀN GIAO CHO TRƯỞNG NHÓM & TV6

* **Bên giao:** TV1 (Khoa — Desktop Client JavaFX)
* **Bên nhận:** Trưởng nhóm & TV6 (Kiểm thử tích hợp & Quản trị Demo G8)
* **Danh mục tệp bàn giao hoàn chỉnh:**
  1. `dist/railway-client-1.0.0-rc1-win64.zip` (Gói cài đặt độc lập)
  2. `dist/SHA256SUMS-client.txt` (Mã băm toàn vẹn SHA256)
  3. `docs/implementation/client-runbook.md` (Sổ tay vận hành chi tiết)
  4. `docs/implementation/client-handover.md` (Tài liệu bàn giao tổng thể này)
  5. `artifacts/evidence/D30/TV1-D30-manifest.csv` (Bảng kê khai toàn bộ 88 tệp bằng chứng)
  6. `artifacts/evidence/D30/TV1-D30-result.log` (Nhật ký thực thi mốc D30)
* **Cam kết:** Phân hệ Client đã sẵn sàng cho buổi tổng duyệt G8. TV1 sẽ có mặt trực tiếp để vận hành giao diện Client theo đúng kịch bản điều phối của nhóm.
