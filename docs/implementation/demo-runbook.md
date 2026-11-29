# TV6-D29 — Offline demo runbook

Candidate D28: `2ddc0b533932cad357ef97a7c296b95a9388ea9f`. Đây là snapshot để chuẩn bị demo,
**chưa phải release G7 được duyệt**. SPEC-01/03/07/08 áp dụng; JavaFX Desktop, TCP,
5 PostgreSQL độc lập và quorum cố định 3/5. Không thay wire contract hoặc migration.

## 1. Chuẩn bị và đóng gói

Thực hiện từ `D:\HTPT`, PowerShell 5.1+, Git, Docker Desktop Linux containers/Compose v2.
Script không tải image, không build Maven ngầm và không tạo tag. `dist/` là output cục bộ
đã ignore; chỉ commit ba file của nhiệm vụ D29. Gói chứa source cố định từ `git archive`,
hai file tooling D29 mới, manifest, checksum và các handoff đã thực sự nhận.

```powershell
$rc = '2ddc0b533932cad357ef97a7c296b95a9388ea9f'
$bundle = 'D:\HTPT\dist\railway-offline-d28-v2'
.\scripts\demo-reset-all.ps1 -Action SelfTest
.\scripts\demo-reset-all.ps1 -Action Package -CandidateRevision $rc -BundlePath $bundle `
  -BackendImage railway-backend-node:tv6-d29-d28 -PostgresImage postgres:16-alpine `
  -ResultLog "$env:TEMP\railway-tv6-d29\package-final.log"
$LASTEXITCODE
```

Backend image phải được build từ checkout sạch đúng `$rc`, có label
`org.opencontainers.image.revision=$rc`; script đối chiếu label và ghi image ID.
Label là khai báo provenance của người build, không phải chứng thực mật mã hay approval.
Không lấy image `:dev` cũ rồi sửa label để gọi là D28. Khi đã có môi trường build:

```powershell
git worktree add --detach "$env:TEMP\railway-d28-build" $rc
docker build --pull=false --label "org.opencontainers.image.revision=$rc" `
  -t railway-backend-node:tv6-d29-d28 -f "$env:TEMP\railway-d28-build\docker\Dockerfile.backend" `
  "$env:TEMP\railway-d28-build"
```

Lệnh build có thể cần cache/dependencies/mạng ở giai đoạn chuẩn bị. **Máy demo chỉ load image**.
Đóng gói trước khi ngắt Internet; kiểm cùng image ID trên cả năm máy. Không dùng máy
đang chạy một đợt nghiệm thu khác hoặc dùng lại volumes cho test cần genesis sạch.

Khi nhận Client TV1-D29, lấy ZIP thật, SHA256 được TV1 bàn giao và source revision đã review;
chạy lại Package vào **đường dẫn mới**, thêm các tham số sau:

```powershell
# Các biến này phải là giá trị bàn giao thật, không lấy từ ví dụ.
# -ClientZip $clientZip -ClientSha256 $clientSha256 -ClientRevision $clientRevision
# -MonitorDirectory $monitorDirectory
```

Monitor handoff cần `monitor.cmd`, `runtime/bin/java.exe`, `lib/` với JAR/dependencies
Windows phù hợp. Launcher phải dùng `monitor.mode=socket` và endpoint thật; JavaFX cần
runtime/dependencies cục bộ. Không đưa bản mock hoặc chỉ source vào rồi gọi là runtime offline.
Client bàn giao sau có revision riêng, được ghi trong `bundle.json`; cần review tương thích
với backend D28 và chạy lại toàn bộ checksum/launch/AC, không tự coi cùng source snapshot.

Package thiếu thành phần vẫn giữ ZIP hỗ trợ kiểm tra riêng, ghi `offlineComplete=false`,
blockers cụ thể và exit **2**. Lỗi command/checksum trả **1**. Exit **0** chỉ nói thao tác đã
chạy đạt; không thay nghiệm thu G7 hoặc GUI/LAN. Không upload mật khẩu `.env` hay journal.

## 2. Kiểm checksum và mang sang máy không Internet

```powershell
# Trên máy chuẩn bị, kiểm bundle và trạng thái đủ thành phần:
.\scripts\demo-reset-all.ps1 -Action Verify -BundlePath $bundle
# Chỉ kiểm integrity, kể cả khi bundle chưa đủ thành phần:
.\scripts\demo-reset-all.ps1 -Action Verify -ChecksumRoot $bundle
# Tạo lại checksum sau một handoff đã được review (rồi đóng gói lại bằng Package):
.\scripts\demo-reset-all.ps1 -Action Checksums -ChecksumRoot $bundle
```

`checksums.sha256` trong bundle dùng đường dẫn tương đối, UTF-8/LF, định dạng
`<sha256>  <path>`, không tự hash chính nó. `artifacts/evidence/D29/checksums.sha256`
đối chiếu script/runbook và ZIP đầu ra từ root repository. Checksum bảo vệ tính toàn vẹn,
không chứng minh nguồn đã được duyệt. Không tái sinh checksum để che một lần mismatch.
Sau thay đổi bất kỳ file trong bundle, ZIP cũ không còn đại diện thư mục đó.

Sao chép ZIP cùng checksum qua USB/LAN; kiểm SHA256 **trước** giải nén. Tại thư mục giải nén:

```powershell
.\demo-reset-all.ps1 -Action Verify -ChecksumRoot .
docker load --input .\backend-image.tar
docker load --input .\postgres-image.tar
```

Nếu thiếu một image tar, dừng phần chạy tương ứng và ghi KHÔNG ĐẠT/BLOCKED. Không pull
thay image khác ở phòng demo. Docker Desktop phải cài sẵn và khởi động được offline.

## 3. Start/stop/reset trên một máy — DEV, không phải G6 LAN

`compose.json` sinh từ DEV Compose của candidate: bỏ tên container/network/volume toàn cục,
bỏ build/profiles, `pull_policy=never`, DB không publish host port, dùng credential demo công khai.
Migration mount trỏ vào snapshot trong bundle. Năm backend chạy `NodeMain` thật; không fallback
sang tiến trình chờ giả. Client ports mặc định `127.0.0.1:9101..9105`, peer Docker `9200`.
Đảm bảo các cổng host của manifest không bị cụm khác chiếm.

```powershell
$bundle = (Get-Location).Path
# Xem kế hoạch, không thay đổi container/storage:
.\demo-reset-all.ps1 -Action Start -BundlePath $bundle -Project railway-demo-d29
# Thực thi sau khi đã load đúng image IDs:
.\demo-reset-all.ps1 -Action Start -BundlePath $bundle -Project railway-demo-d29 -Execute
# Stop giữ toàn bộ volumes; dùng lại cùng Project khi resume/recovery:
.\demo-reset-all.ps1 -Action Stop -BundlePath $bundle -Project railway-demo-d29 -Execute
# Reset toàn cụm: dừng toàn bộ cụm cũ rồi tạo cụm mới với 5 volumes mới:
.\demo-reset-all.ps1 -Action Reset -BundlePath $bundle -Project railway-demo-d29 `
  -NextProject railway-demo-d29-clean01 -Execute
```

Reset từ chối NextProject đã có container/volume, hoặc trùng Project hiện tại. Nếu stop lỗi,
không start cụm mới. Volumes cũ được giữ; không có `down -v`, SQL reset từng Node hay prune.
Sau Reset, sử dụng **NextProject** cho mọi start/stop/log/fault. Không dùng Reset khi test recovery.
Chỉ reset sau khi mọi Client/Monitor ngừng gửi request và nhóm đã lưu evidence cần giữ.
Không tự xóa journal: request UNKNOWN phải được lookup/retry cùng requestId trên **cụm cũ**
trước khi bắt đầu phiên demo mới; tách phiên Client/journal theo hướng dẫn TV1.

Start thành công chưa khẳng định đã có Leader/quorum hay dữ liệu genesis đúng. Kiểm thật:

```powershell
$endpoints = 'node-1@127.0.0.1:9101,node-2@127.0.0.1:9102,node-3@127.0.0.1:9103,node-4@127.0.0.1:9104,node-5@127.0.0.1:9105'
.\source\scripts\select-leader.ps1 -Endpoints $endpoints -AsJson -LogPath "$env:TEMP\demo-leader.log"
docker compose -p railway-demo-d29 -f .\compose.json ps -a
docker compose -p railway-demo-d29 -f .\compose.json logs --no-color --timestamps --tail 200
```

Leader động; kiểm `storageHealthy`, role/term/commitIndex/lastApplied thật, 10 ghế G01–G10
qua Client, không suy quorum từ số socket mở. Dùng log `requestId` và SQL read-only ở từng
PG đã catch-up để đối chiếu vé. Không thực hiện SQL write từ Client/Monitor.

## 4. LAN — cần cả nhóm, không điều khiển reset từ một máy

Không dùng DEV `compose.json` trên năm laptop. Trên mỗi Laptop 1–5, dùng
`source/docker/lan.yml`, `source/database/migration`, cùng hai image đã load và env riêng ngoài Git:
`NODE_ID`, `LAN_IP` thực đo, đủ năm `NODE_PEERS`, `DB_NAME=railway_nodeN`,
`DB_PASSWORD`, `BACKEND_IMAGE`, `POSTGRES_IMAGE`. Laptop 6 chỉ Client/Monitor.

```powershell
docker compose --env-file C:\demo\node-local.env -f .\source\docker\lan.yml config --quiet
docker compose --env-file C:\demo\node-local.env -f .\source\docker\lan.yml up -d --no-build --pull never
docker compose --env-file C:\demo\node-local.env -f .\source\docker\lan.yml ps -a
docker compose --env-file C:\demo\node-local.env -f .\source\docker\lan.yml logs --no-color --timestamps --tail 200
# Stop/resume cùng project/env; bảo toàn volume:
docker compose --env-file C:\demo\node-local.env -f .\source\docker\lan.yml stop
```

Giữ project/env ổn định khi restart. Mở firewall 9100 đúng phạm vi Client, 9200 chỉ năm voter;
không tắt toàn bộ firewall. Đo IP thực sau đổi Wi-Fi, cập nhật endpoint map Client/Monitor,
không dùng IP mẫu làm địa chỉ đã nghiệm thu. `collect-node-status.ps1` cũ chỉ nhận một HostAddress
và dev ports, **không dùng nó để chứng nhận năm IP LAN**; dùng Monitor socket hoặc
`select-leader.ps1 -Endpoints` với đủ năm IP thực. Một lần probe không chứng minh mesh hai chiều.

Mạng dự phòng: router/hotspot riêng tắt AP isolation, đo lại IP cả nhóm, cập nhật peer map
đồng bộ, restart backend giữ volume và kiểm chéo lại. Chưa phối hợp đủ năm laptop thì ghi
KHÔNG ĐẠT/BLOCKED, không ghi LAN PASS. Reset LAN sạch phải đồng bộ dừng cả năm máy và
tạo năm storage genesis mới theo SPEC-08; runner D29 này chỉ tự reset DEV một host.

## 5. Trình tự demo và ghi kết quả

1. Ghi candidate/tooling/client revisions, image IDs, checksum, thời điểm và môi trường thật.
2. AC01/02: 10 ghế; đặt thành công phải commit+apply. AC03: 6 requestId riêng tranh G05,
   đúng một CONFIRMED/ACTIVE; lookup mọi UNKNOWN. AC04: không vé ACTIVE thứ 11.
3. AC05/07: dừng follower/Leader động thật, ghi tiếp khi majority hợp lệ. AC06: còn 2/5,
   requestId mới sau fault không được commit mới. Response cũ trả muộn không tính là ghi mới.
4. AC08: restart cùng volume và catch-up. AC09: partition peer TCP thật 3–2, không chỉ tắt icon.
5. AC10: mất response giữ nguyên requestId/payload, lookup/retry; thu log và SQL từ từng Node.
6. Mỗi case ghi input/expected/actual, thời điểm fault, owner/PR và PASS/FAIL/BLOCKED/NOT_RUN.
   P0/P1 chưa xử lý bàn giao đúng owner; không ghi test chưa chạy là PASS.

Tham chiếu runner đã có: `source/scripts/g5-acceptance.ps1`, `g6-lan-fault.ps1`,
`source/integration-tests/.../AcceptanceSuiteTest.java`; đọc tham số/điều kiện của từng runner
trước chạy, không dùng mặc định ghi đè evidence cũ. G7 checker vẫn quyết định riêng điều kiện
release: cần review PR TV1–TV5-D28, nghiệm thu thật và xử lý các blocker D28.

## 6. Nghiệm thu D29 tại máy chuẩn bị

Ngày chạy: **30/11/2026, Asia/Saigon** (timestamp raw UTC có thể là 29/11).
Windows PowerShell 5.1, Docker Engine 29.4.3, Maven 3.9.11. Chỉ sửa ba file được giao.
Không có release tag G7. Các output package đặt trong `dist/`, không commit image/ZIP vào Git.

| Hạng mục | Kết quả thực tế | Minh chứng / giới hạn |
|---|---|---|
| `-Action SelfTest` | **ĐẠT**, exit 0, 13 ca | Project hợp lệ/sai phạm vi; start offline; stop giữ volume; reset đúng thứ tự; từ chối cùng project; stop lỗi chặn start; fake lifecycle thành công; không có lệnh xóa; checksum đúng; phát hiện sửa file; chặn path traversal; chặn manifest rỗng. Tất cả synthetic/fake, không phải fault thật. |
| Default Plan | **ĐẠT**, exit 0 | In kế hoạch stop toàn cụm/tạo project mới, không thực thi Docker hay SQL. |
| Build backend D28 | **ĐẠT**, actual exit 0 | Checkout sạch `2ddc0b5`, `docker build --pull=false --label org.opencontainers.image.revision=<full RC> ...`; Dockerfile dùng Java 21, `-DskipTests`. Không gọi đây là test PASS. |
| Image backend | **ĐẠT**, export thật | `sha256:11a8e976d25bef3bf84eb340a92fe7cf09ea5ba9cf03c690f53f74ac50970de4` |
| Image PostgreSQL | **ĐẠT**, export thật | `sha256:f4610795587492cd4fb887c2dc3de301b813278bb6f616992061141b5f15ac36` (`postgres:16-alpine`) |
| Package preflight | **ĐẠT phần export/ZIP/integrity**, final readiness **KHÔNG ĐẠT**, exit 2 | `dist/railway-offline-d28-preflight.zip`; checksum kiểm 476 file; thiếu Client D29 và Monitor offline runtime. Không biến exit 2 thành final PASS. |
| Generated Compose | **ĐẠT**, actual exit 0 | `docker compose -p railway-demo-d29-validation -f dist/railway-offline-d28-preflight/compose.json config --quiet` |
| Monitor build | **ĐẠT phần JAR**, chưa đủ runtime offline | Lần `mvn -o ... install -DskipTests` FAIL vì thiếu cached install-plugin 3.1.2; đổi sang `mvn -o -B -ntp -pl desktop-monitor -am package -DskipTests` đã exit 0 trên cùng checkout. JAR Java release 21 được build bằng JDK có sẵn 25; chưa có runtime Windows 21 được bàn giao. Không tính test/GUI PASS. |
| Start/stop/reset Docker thật | **KHÔNG ĐẠT / NOT_RUN** | Cổng 9101–9105/9201–9205 đang thuộc cụm `railway-backend-node-*` có sẵn. Không dừng cụm đó để lấy cổng; chỉ kiểm fake adapter + plan + Compose config. Chưa chứng minh reset genesis/Leader bằng lifecycle thật. |
| Client jpackage D29 | **KHÔNG ĐẠT / BLOCKED** | Có script và log TV1 trong repo nhưng máy này chưa có ZIP/runtime bàn giao thật; cần TV1 chuyển file + checksum + source revision đã review. |
| Monitor offline launch | **KHÔNG ĐẠT / BLOCKED** | Chưa có Windows runtime 21 và gói launcher/lib hoàn chỉnh; JAR build được chưa chứng minh mở GUI offline. Cần chuẩn bị runtime/launcher, kiểm dependency, tắt Internet và mở thử. |
| Offline final / LAN thật | **KHÔNG ĐẠT / NOT_RUN** | Chưa đủ hai desktop runtime; chưa phối hợp sáu laptop, chưa chạy AC bằng package cuối. |

Raw logs cục bộ: `%TEMP%\railway-tv6-d29\selftest.log`, `plan.log`, `docker-build.log`,
`monitor-build.log`, `monitor-package.log`, `package-preflight.log`, `package-final.log`.
Checksum và tóm tắt actual exits được giữ trong `artifacts/evidence/D29/checksums.sha256`.
Gói cuối chuẩn bị tại `dist/railway-offline-d28-v2.zip` vẫn phải đọc `bundle.json` và exit Verify;
đường dẫn file tồn tại/checksum đúng không đồng nghĩa đủ điều kiện demo.

G7 còn các blocker D28: AC05 conditional regression, thiếu hồ sơ PR approvals/G6 thật và
test sinh lại CSV tracked khi verify. D29 tooling không tự đóng các blocker đó.
