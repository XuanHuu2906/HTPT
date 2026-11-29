# SỔ TAY VẬN HÀNH VÀ ĐÓNG GÓI DESKTOP CLIENT (CLIENT RUNBOOK)

> **Dự án:** Hệ thống Bán Vé Tàu Cao Tốc Phân Tán SE-001 — Nhóm 6  
> **Thành viên phụ trách:** TV1 (Khoa — Desktop Client JavaFX, package `vn.nhom6.railway.client`)  
> **Mã nhiệm vụ:** TV1-D29 (Đóng gói JavaFX Desktop và hướng dẫn chạy)  
> **Phiên bản phát hành:** `1.0.0-rc1` (Release Candidate)  
> **Nền tảng mục tiêu:** Windows 10 / Windows 11 64-bit (x86_64)

---

## 1. THÔNG TIN CHUNG & PHIÊN BẢN

Tài liệu này cung cấp toàn bộ hướng dẫn cho kỹ thuật viên triển khai, thành viên kiểm thử tích hợp (TV6) và người dùng cuối về cách đóng gói, cấu hình endpoint ngoài, khởi chạy và xử lý sự cố cho ứng dụng Desktop Client JavaFX.

* **Tên ứng dụng:** Railway Distributed System — Desktop Booking Client
* **Phiên bản:** `1.0.0-rc1`
* **Công nghệ cốt lõi:** Java 21 LTS, JavaFX 21, kết nối cụm 5 Node qua TCP Socket thuần LAN/localhost (`SocketBookingClient`).
* **Trạng thái đóng băng (Freeze):** Đã đóng băng giao diện và mã nguồn frontend từ mốc D28; bản đóng gói này chạy hoàn toàn ở chế độ `RELEASE` (`release.mode=true`), tuyệt đối không chứa dữ liệu giả lập (Mock/Fake/Fixture) trong luồng nghiệp vụ.

---

## 2. YÊU CẦU HỆ THỐNG

### 2.1. Dành cho máy đích chạy bản đóng gói (Target Machine / Máy khác trong LAN)
* **Hệ điều hành:** Windows 10 64-bit hoặc Windows 11 64-bit.
* **Java Runtime:** **KHÔNG CẦN CÀI ĐẶT JAVA HAY MAVEN.** Ứng dụng đã được đóng gói kèm một HotSpot JVM runtime rút gọn (Java 21.0.13) chuyên biệt trong thư mục `runtime/`.
* **Phần cứng khuyến nghị:** CPU 2 nhân trở lên, RAM tối thiểu 2 GB trống, dung lượng đĩa trống tối thiểu 250 MB.
* **Màn hình:** Độ phân giải tối thiểu 1040 x 720 (khuyến nghị 1280 x 800 trở lên).
* **Mạng:** Kết nối mạng LAN chung với cụm 5 voter hoặc máy host chạy Docker dev cluster.

### 2.2. Dành cho máy biên dịch đóng gói (Build Machine)
* **JDK:** Eclipse Adoptium JDK 21 (hoặc OpenJDK 21+) hỗ trợ công cụ `jpackage` trên PATH.
* **Build tool:** Apache Maven 3.9+ hỗ trợ cờ `-Dmaven.compiler.release=21`.
* **Shell:** PowerShell 5.1 hoặc PowerShell 7+.

---

## 3. CẤU TRÚC GÓI PHÁT HÀNH

Sau khi đóng gói, sản phẩm được lưu tại thư mục `dist/` và được nén thành tệp ZIP:

```text
dist/
├── railway-client-1.0.0-rc1-win64.zip     # Gói nén phân phối đầy đủ bàn giao cho TV6
├── SHA256SUMS-client.txt                  # Bảng băm toàn vẹn SHA256
└── railway-client/                        # Thư mục ứng dụng độc lập (app-image)
    ├── railway-client.exe                 # Trình khởi chạy nhị phân (Launcher)
    ├── README.txt                         # Hướng dẫn nhanh cho người dùng cuối
    ├── app/                               # Các tệp JAR chương trình và cấu hình jpackage
    │   ├── desktop-client-1.0.0-SNAPSHOT.jar
    │   ├── shared-1.0.0-SNAPSHOT.jar
    │   ├── javafx-controls-21.0.2-win.jar
    │   ├── javafx-fxml-21.0.2-win.jar
    │   ├── jackson-databind-2.19.2.jar
    │   └── railway-client.cfg
    ├── config/                            # CẤU HÌNH NGOÀI ĐẶT BÊN CẠNH ỨNG DỤNG
    │   ├── client.properties              # Cấu hình nạp mặc định (sửa được không cần build lại)
    │   ├── client.properties.example      # File mẫu hồ sơ dev (Docker localhost 9101..9105)
    │   └── client-lan.properties.example  # File mẫu hồ sơ LAN (6 laptop, port 9100)
    └── runtime/                           # Java 21 LTS HotSpot Runtime nhúng kèm
        ├── bin/server/jvm.dll
        ├── lib/
        └── release
```

---

## 4. HƯỚNG DẪN ĐÓNG GÓI TỪ MÃ NGUỒN

### 4.1. Đóng gói tự động qua script của TV1 (Khuyến nghị)
Mở PowerShell tại thư mục gốc của repository `HTPT` và thực thi:

```powershell
# Đóng gói đầy đủ (chạy test kiểm chứng, jpackage app-image, zip và sinh SHA256):
powershell -ExecutionPolicy Bypass -File .\scripts\package-client.ps1 -Action Build

# Đóng gói nhanh bỏ qua bước chạy lại unit test:
powershell -ExecutionPolicy Bypass -File .\scripts\package-client.ps1 -Action Build -SkipTests
```

### 4.2. Đóng gói thủ công qua Maven & jpackage
Nếu không dùng script, các bước thực thi thủ công tuần tự như sau:

1. **Biên dịch và đóng gói JAR release qua Maven:**
   ```powershell
   mvn -B -ntp -pl desktop-client -am clean package -Prelease "-Dmaven.compiler.release=21"
   ```
   *Lệnh này tạo `desktop-client-1.0.0-SNAPSHOT.jar` không chứa mock/fake và sao chép toàn bộ thư viện runtime vào `desktop-client/target/lib`.*

2. **Chuẩn bị thư mục đầu vào jpackage:**
   ```powershell
   New-Item -ItemType Directory -Path desktop-client\target\jpackage-input -Force
   Copy-Item desktop-client\target\desktop-client-1.0.0-SNAPSHOT.jar desktop-client\target\jpackage-input\
   Copy-Item desktop-client\target\lib\*.jar desktop-client\target\jpackage-input\
   ```

3. **Chạy jpackage tạo app-image:**
   ```powershell
   jpackage `
     --type app-image `
     --name railway-client `
     --input "desktop-client/target/jpackage-input" `
     --main-jar "desktop-client-1.0.0-SNAPSHOT.jar" `
     --main-class "vn.nhom6.railway.client.MainLauncher" `
     --dest "dist" `
     --app-version "1.0.0" `
     --vendor "Nhom 6" `
     --description "He thong ban ve tau cao toc SE-001 - Desktop Client" `
     --java-options "-Drelease.mode=true" `
     --java-options "-Dclient.mode=socket"
   ```

4. **Sao chép cấu hình mẫu ra ngoài ứng dụng:**
   ```powershell
   New-Item -ItemType Directory -Path dist\railway-client\config -Force
   Copy-Item desktop-client\src\main\resources\config\client.properties dist\railway-client\config\client.properties.example
   Copy-Item desktop-client\src\main\resources\config\client-lan.properties dist\railway-client\config\client-lan.properties.example
   Copy-Item desktop-client\src\main\resources\config\client.properties dist\railway-client\config\client.properties
   ```

5. **Nén ZIP và băm SHA256:**
   ```powershell
   Compress-Archive -Path "dist\railway-client" -DestinationPath "dist\railway-client-1.0.0-rc1-win64.zip" -Force
   Get-FileHash -Path "dist\railway-client-1.0.0-rc1-win64.zip" -Algorithm SHA256
   ```

---

## 5. HƯỚNG DẪN KIỂM TRA TÍNH TOÀN VẸN GÓI (VERIFY)

Sau khi tạo gói, chạy lệnh sau để kiểm tra tự động toàn bộ tiêu chuẩn vệ sinh:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\package-client.ps1 -Action Verify
```

**Các mục kiểm tra tự động bao gồm:**
1. Sự tồn tại của file thực thi `railway-client.exe`.
2. Tính toàn vẹn của Java 21 runtime nhúng kèm (`runtime/bin/server/jvm.dll` và `runtime/release`).
3. Khớp mã băm SHA256 của tệp `railway-client-1.0.0-rc1-win64.zip`.
4. Sự hiện diện của các tệp cấu hình mẫu trong thư mục `config/`.
5. Vệ sinh tệp JAR: Quét toàn bộ lớp, đảm bảo **0 lớp Mock, 0 lớp Fake, 0 lớp gói dev**.
6. Vệ sinh tệp nhạy cảm: Đảm bảo **0 tệp nhật ký `.log`, 0 tệp journal `.jsonl/.lock`, 0 khóa mật**.

---

## 6. HƯỚNG DẪN CẤU HÌNH ENDPOINT BÊN NGOÀI

### 6.1. Thứ tự ưu tiên nạp cấu hình (Theo SPEC D16/D29)
Ứng dụng tìm và nạp cấu hình theo thứ tự ưu tiên giảm dần:
1. **System Property Java:** Cờ `-Dclient.config=<đường dẫn>` hoặc từng tham số `-Ddev.node.node-1.client.host=...`.
2. **Biến môi trường:** Biến `CLIENT_CONFIG` hoặc `CLUSTER_PROFILE`.
3. **Tệp cấu hình bên cạnh ứng dụng:** Tệp `config/client.properties` hoặc `client.properties` nằm cùng thư mục với `railway-client.exe` (hoặc tại thư mục làm việc hiện hành).
4. **Classpath mặc định:** Cấu hình đóng gói mặc định bên trong JAR.

### 6.2. Cấu hình chạy trên môi trường DEV (Docker Localhost 5 Node)
Khi chạy thử nghiệm với Docker Desktop trên một máy duy nhất:
* Mở tệp `dist/railway-client/config/client.properties`:
  ```properties
  cluster.profile=dev
  client.mode=socket
  client.selectionStrategy=ROUND_ROBIN

  dev.cluster.nodes=node-1,node-2,node-3,node-4,node-5
  dev.node.node-1.client.host=127.0.0.1
  dev.node.node-1.client.port=9101
  dev.node.node-2.client.host=127.0.0.1
  dev.node.node-2.client.port=9102
  dev.node.node-3.client.host=127.0.0.1
  dev.node.node-3.client.port=9103
  dev.node.node-4.client.host=127.0.0.1
  dev.node.node-4.client.port=9104
  dev.node.node-5.client.host=127.0.0.1
  dev.node.node-5.client.port=9105
  ```

### 6.3. Cấu hình chạy trên MẠNG LAN THẬT (Mô hình 6 Laptop)
Khi ráp nối trên hệ thống mạng LAN thật:
1. Sao chép nội dung từ `config/client-lan.properties.example` sang `config/client.properties` (hoặc đặt `cluster.profile=lan`).
2. Thay thế các IP placeholder `192.168.1.10x` bằng địa chỉ IP thật của 5 laptop chạy voter backend do TV6-D24 / TV3-D08 cung cấp.
3. Cổng Client kết nối luôn là **`9100`** trên cả 5 máy backend.
4. Lưu tệp và khởi động lại ứng dụng.

> [!IMPORTANT]
> Tuyệt đối không để nguyên IP placeholder (`192.168.1.101..105` hoặc `backend-node1`). Chế độ release sẽ chủ động chặn khởi động (fail-fast) nếu phát hiện các giá trị placeholder này.

---

## 7. HƯỚNG DẪN KHỞI CHẠY ỨNG DỤNG

### Cách 1: Khởi chạy trực tiếp từ gói độc lập (Khuyến nghị cho Demo & Kiểm thử)
1. Giải nén tệp `railway-client-1.0.0-rc1-win64.zip` vào một thư mục bất kỳ (ví dụ: `C:\Railway\railway-client`).
2. Điều chỉnh tệp cấu hình `config\client.properties` cho phù hợp với cụm mạng.
3. Nhấp đúp vào tệp `railway-client.exe` (hoặc mở cửa sổ lệnh và gõ `.\railway-client.exe`).

### Cách 2: Khởi chạy từ dòng lệnh với file cấu hình chỉ định
Người dùng có thể chỉ định một tệp cấu hình bất kỳ ngoài thư mục ứng dụng:
```powershell
.\dist\railway-client\railway-client.exe -Dclient.config=D:\my-configs\cluster-test.properties
```

### Cách 3: Fallback qua Maven (Dành cho máy phát triển)
Nếu cần chạy trực tiếp từ mã nguồn trong IDE hoặc môi trường phát triển:
```powershell
mvn -B -ntp -pl desktop-client javafx:run "-Dmaven.compiler.release=21"
```

---

## 8. CƠ CHẾ AN TOÀN & FAIL-FAST TRONG BẢN RELEASE

Để ngăn chặn hoàn toàn hiện tượng báo cáo tiến độ sai hoặc bán vé giả lập trong ngày bảo vệ:
1. **Chỉ dùng `SocketBookingClient`:** Không có đường dẫn nào trong giao diện release cho phép chuyển sang `MockBookingClient` hay nạp dữ liệu vé giả.
2. **Khóa nhãn giao diện:** Khu vực hiển thị nguồn dữ liệu luôn mang nhãn `TCP SOCKET / CỤM THẬT`, không xuất hiện bất kỳ nhãn `DEMO / MOCK / FIXTURE`.
3. **Từ chối cấu hình lỗi (Fail-Fast):**
   * Nếu thiếu endpoint hoặc không kết nối được tới bất kỳ Node nào: Ứng dụng hiển thị màn hình thông báo lỗi cấu hình với thông điệp rõ ràng, từ chối mở sơ đồ ghế đặt vé.
   * Nếu cấu hình chứa IP placeholder hoặc hostname Docker khi bật `lan`: Ứng dụng từ chối nạp và yêu cầu cập nhật IP thật.

---

## 9. VỊ TRÍ DỮ LIỆU NGƯỜI DÙNG & QUYỀN RIÊNG TƯ

* **Vị trí lưu trữ Journal (D14):**
  * Trên Windows, journal và lock file được lưu mặc định tại:
    `%LOCALAPPDATA%\railway-client\journal\` (ví dụ: `C:\Users\<TênNgườiDùng>\AppData\Local\railway-client\journal\`).
  * Có thể ghi đè vị trí này bằng cờ JVM: `-Drailway.journal.dir=<đường dẫn>`.
  * **Tính an toàn quyền ghi:** Thư mục cài đặt `dist/railway-client` hoàn toàn có thể đặt ở chế độ Read-Only (như `Program Files`), ứng dụng vẫn hoạt động bình thường vì dữ liệu người dùng được ghi riêng vào `AppData\Local`.
* **Dọn dẹp sau buổi Demo:**
  * Thư mục journal chứa các bản ghi yêu cầu đặt vé đang chờ xử lý cục bộ. Sau buổi diễn tập hoặc kiểm thử nghiệm thu, kỹ thuật viên có thể xóa sạch lịch sử bằng cách xóa thư mục:
    ```powershell
    Remove-Item -Recurse -Force "$env:LOCALAPPDATA\railway-client\journal"
    ```

---

## 10. XỬ LÝ SỰ CỐ THƯỜNG GẶP (TROUBLESHOOTING)

| Hiện tượng | Nguyên nhân | Biện pháp khắc phục |
|---|---|---|
| **Màn hình đỏ báo lỗi cấu hình ngay khi mở app** | Cấu hình chứa IP placeholder (ví dụ `192.168.1.101`) hoặc không tìm thấy danh sách node | Mở `config/client.properties`, điền đúng IP của các máy trong mạng LAN hoặc chuyển về `cluster.profile=dev` nếu chạy localhost. |
| **Thanh trạng thái báo "KHÔNG KẾT NỐI ĐƯỢC CỤM"** | Cụm 5 Node chưa khởi động hoặc tường lửa Windows trên máy backend chặn cổng 9100..9105 | 1. Kiểm tra Docker/Backend đã chạy chưa.<br>2. Dùng lệnh `Test-NetConnection -ComputerName <IP> -Port <Port>` để kiểm tra thông tuyến TCP. |
| **Báo lỗi `OverlappingFileLockException` hoặc không mở được app lần 2** | Tiến trình Client trước đó bị treo nền và đang giữ khóa `journal.lock` | Mở Task Manager hoặc PowerShell: `Get-Process railway-client \| Stop-Process -Force`. Sau đó xóa file `journal.lock` trong `%LOCALAPPDATA%\railway-client\journal\`. |
| **Chữ bị tràn hoặc cắt bớt trên màn hình nhỏ** | Độ phân giải màn hình máy tính dưới 1040 x 720 | Ứng dụng đã được khóa kích thước tối thiểu `1040 x 720`. Chỉnh độ phóng đại hiển thị (Windows Display Scale) về 100% hoặc tăng độ phân giải màn hình. |

---

## 11. QUY TRÌNH BÀN GIAO CHO TV6

TV1 thực hiện bàn giao gói phân phối cho TV6 theo các hạng mục sau:

1. **Tệp nhị phân bàn giao:**
   * Đường dẫn cục bộ: `dist/railway-client-1.0.0-rc1-win64.zip`
   * Bảng mã băm toàn vẹn: `dist/SHA256SUMS-client.txt`
2. **Cam kết phân định trách nhiệm:**
   * TV1 bàn giao gói ứng dụng Client độc lập kèm mã SHA256.
   * TV1 **KHÔNG** tạo tag G7, **KHÔNG** push commit lên remote repository, **KHÔNG** tự ý can thiệp vào các script khởi chạy cụm hoặc Docker của TV6.
   * TV6 sử dụng file ZIP này để tích hợp vào gói Demo tổng cuối ngày và ký mã băm chung `checksums.sha256`.

---

## 12. BẢNG ĐỐI CHIẾU SPEC & TIÊU CHÍ NGHIỆM THU (AC / FR)

| Tiêu chuẩn / Tiêu chí | Mã đối chiếu | Trạng thái | Minh chứng kiểm chứng |
|---|---|---|---|
| Đóng gói độc lập kèm runtime Java 21 | TV1-D29 / SPEC-08 | **PASS** | `dist/railway-client/` chứa `runtime/` HotSpot JVM 21.0.13, chạy không cần cài Java ngoài. |
| Cấu hình endpoint ngoài sửa được không cần build lại | TV1-D16 / TV1-D29 | **PASS** | Tệp `dist/railway-client/config/client.properties` và cờ `-Dclient.config` nạp thành công. |
| Vệ sinh gói release (0 Mock, 0 Fake, 0 Log cũ) | TV1-D28 / AGENTS.md | **PASS** | `package-client.ps1 -Action Verify` kiểm tra 100% JAR và tệp trong gói đạt chuẩn. |
| Thư mục dữ liệu người dùng tại `%LOCALAPPDATA%` | SPEC-08 §4 / TV1-D14 | **PASS** | `ClientPackagingConfigTest` và chạy thực tế tạo file tại `%LOCALAPPDATA%\railway-client\journal`. |
| Fail-fast khi cấu hình placeholder / sai quy chuẩn | TV1-D28 / SPEC-03 | **PASS** | Kiểm thử K1 kích hoạt màn hình báo lỗi cấu hình rõ ràng, từ chối dùng dữ liệu giả. |
| Kiểm thử trên máy Windows khác | TV1-D29 | **BLOCKED (Ghi nhận trung thực)** | Không có máy tính vật lý thứ 2 tiếp cận được trong phiên làm việc; đã cung cấp quy trình kiểm thử 5 bước cho TV6. |
