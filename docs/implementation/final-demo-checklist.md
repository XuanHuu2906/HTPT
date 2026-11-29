# TV6-D30 — Final demo checklist và collector G8

Owner TV6, phối hợp TV1–TV5. Nguồn: SPEC-01 AC02/03/06/07/08, SPEC-03 TCP,
SPEC-07 evidence và SPEC-08 deployment/recovery. Không sửa contract, Raft hoặc schema.
**Checklist/dry-run đạt riêng; G8 live chưa được nghiệm thu.**

## 1. Khóa phiên demo và đầu vào D29

- [ ] Chốt lịch dùng riêng cụm; ghi người điều phối, người thao tác từng Node, người review.
- [ ] Ghi source/tooling SHA, PR đã duyệt, package SHA256, image ID trên từng máy và client revision.
- [ ] Chạy `demo-reset-all.ps1 -Action Verify -BundlePath <bundle>` và lưu exit code thật.
  Gói D29 hiện có: `dist/railway-offline-d28-v2.zip`, production candidate
  `2ddc0b533932cad357ef97a7c296b95a9388ea9f`; `offlineComplete=false`, không phải G7 release.
  Source/tooling D29: `b9fc53f83cdd4ccad41fa820795b955d48598055`.
- [ ] Nhận ZIP/runtime Client TV1 và runtime/launcher Monitor, kiểm offline launch; không chỉ kiểm JAR tồn tại.
- [ ] Đủ 5 Backend+5 PostgreSQL riêng, cùng image đã khóa. Laptop 6 không phải voter.
- [ ] LAN: ghi IP/hostname thực đo, port 9100/9200, DB/container/project của từng laptop;
  kiểm mesh hai chiều, firewall đúng phạm vi, đồng hồ và deadline đã thống nhất.
- [ ] Dữ liệu khởi đầu: SE-001 đủ G01–G10; G02/G05/G06/G07 trống; không có request UNKNOWN chưa giải quyết.
  Chỉ tạo genesis mới trước phiên theo runbook D29; **không reset giữa fault và recovery**.
- [ ] Đọc các blocker D28/D29 trong `final-report.md`. Thiếu điều kiện thì ghi BLOCKED, không tick thay PASS.

Thư mục evidence mỗi phiên phải mới, ví dụ `$env:TEMP\railway-g8-<runId>`; giữ nguyên cả log lỗi.
Hai file nộp của TV6-D30 là checklist này và `artifacts/evidence/D30/final-report.md`.
Collector và rehearsal bên dưới nằm ngay trong tài liệu, không cần thêm script thứ ba vào Git.

## 2. Bảng thao tác G8 live — chỉ chạy khi nhóm tập trung

| Thứ tự / ID | Thao tác thật | Expected và evidence bắt buộc | Owner |
|---|---|---|---|
| G8-00 | Thu baseline, GET_SEATS, NODE_STATUS từng Node | 10 ghế; G02/G05 còn trống; 1 Leader động sau ổn định; ghi term/index và 5 volume IDs | TV3/TV6 |
| G8-01 / AC02 | JavaFX BOOK **G02**, 1 requestId mới | CONFIRMED chỉ sau commit+apply; đúng 1 ACTIVE G02; request_results và applied index khớp SQL/log | TV1/TV2/TV4 |
| G8-02 / AC03 | 6 Client cùng latch BOOK **G05**, 6 requestId khác nhau | Cụm khỏe: đúng 1 CONFIRMED/ACTIVE G05, 5 APPLIED_REJECTED; lookup mọi UNKNOWN, lưu latency và từng ID | TV1/TV2/TV6 |
| G8-03 / AC07 | Thu status ngay trước fault; **kill Leader vừa phát hiện**; giữ PG | Ghi tên máy/container, thời điểm/command/exit; Leader mới khác Leader cũ, term hợp lệ; BOOK G06 mới commit+apply khi quorum hợp lệ | TV3/TV4/TV5 |
| G8-04 / AC06 | Giữ Leader cũ offline, dừng thêm **2 voter khác** để còn **2/5**; BOOK G07 bằng ID mới sau fault | Thiếu 3 voter, không có xác nhận/commit mới cho request này trong cửa sổ mất quorum; ghi ảnh status, log term/index và SQL trên 2 DB còn sống trước khôi phục | TV4/TV5/TV2 |
| G8-05 / AC08 | Thu log trước recovery; start lại cả 3 backend đã dừng với **đúng volume cũ** | 5/5 trở lại, 1 Leader sau ổn định; catch-up tới committed state chung; SQL ghế/vé/request_results khớp; volume IDs không đổi | TV2/TV4/TV5 |
| G8-06 | Tra cứu lại G07 UNKNOWN bằng **cùng requestId** sau recovery | Request có thể commit sau khi quorum trở lại; không lấy kết quả đó làm lỗi AC06. Tối đa 1 hiệu ứng, không đổi ID để thử lại | TV1/TV2/TV3 |

“2/5 loss” trong phiên này nghĩa là **chỉ còn 2/5 voter phối hợp**, phải dừng ba Node tổng cộng;
khác với mất hai Node nhưng còn 3/5. Không hardcode Node 1 là Leader. `docker kill` là lỗi tiến trình
container, không phải bằng chứng mất laptop vật lý. Dừng có grace timeout cũng phải ghi đúng loại fault.

Không coi riêng chuỗi demo này là tất cả AC01–AC10: AC04/05/09/10 và P1 vẫn cần evidence phù hợp,
đúng candidate; không lấy lần PASS cũ khác binary thay nghiệm thu release cuối.

### Lệnh chuẩn bị cho thao tác live

Từ root repo đã khóa; `$endpoints` phải là map đủ năm client endpoint thực. Collector đọc status
tuần tự nên không phải snapshot nguyên tử; socket mở/health xanh không chứng minh quorum.

```powershell
.\scripts\select-leader.ps1 -Endpoints $endpoints -AsJson -LogPath "$run\leader-before.log"
# Kiểm JSON hợp lệ và actual exit=0, đủ năm node healthy trước khi fault.
# Nhóm ghi lại mapping nodeId -> backend/PG/host; không tự suy từ tên laptop.
# G05 CLI, sau khi build runner đúng candidate và có classpath Surefire:
$xml = [xml](Get-Content integration-tests/target/surefire-reports/TEST-vn.nhom6.railway.tests.ConcurrentBookingRunner.xml -Raw)
$cp = ($xml.testsuite.properties.property | Where-Object name -eq 'java.class.path').value
# $leaderHost/$leaderPort/$leaderId lấy từ status/map thực ngay trước gửi:
& "$env:JAVA_HOME\bin\java.exe" -cp $cp vn.nhom6.railway.tests.ConcurrentBookingRunner `
  --live $leaderHost $leaderPort $leaderId 5000 *> "$run\g05-concurrency.log"
$LASTEXITCODE
```

CLI chỉ gửi booking và ghi kết quả; phải lookup UNKNOWN và đối chiếu SQL riêng. Không chạy CLI
trước khi G05 trống, không chạy nhiều lần vào ghế đã bán rồi kết luận sai. BOOK G02/G06/G07
thực hiện qua Client TCP đúng SPEC-03. G07 phải có requestId mới sinh **sau thời điểm mất quorum**.

Trên đúng host Leader đã ghi, lưu mapping và collector trước khi kill:

```powershell
# Chỉ trên cụm demo đã khóa lịch; $leaderContainer là tên thật vừa đối chiếu.
docker kill --signal KILL $leaderContainer
$LASTEXITCODE
# Không xóa/recreate container hoặc volume. Hai follower dừng thêm cũng lưu command/exit riêng.
# Trong finally/recovery, trên từng host đã thao tác:
.\scripts\restart-node.ps1 -ContainerName $stoppedContainer -LogPath "$run\restart-node.log"
```

Thu pre-fault/before-recovery trước khi bật lại. Một restart lỗi không được ngăn việc khôi phục
các host còn lại. Giữ danh sách container đã dừng trong phiên, khôi phục từng cái trong `finally`,
lưu mọi lỗi cleanup; không chạy `demo-reset-all.ps1 -Action Reset` để làm đẹp kết quả recovery.

## 3. Collector tái sử dụng — Fixture hoặc đọc tại đúng host

Copy block `G8-TOOLS` dưới đây vào PowerShell để định nghĩa hàm. Không có lệnh kill/start/reset
trong collector. Chế độ Host chạy **trên laptop sở hữu Node/PG đó**, lặp trên cả năm host rồi gom
thư mục về Laptop 6; không gọi container của laptop khác qua Docker local. Không bật remoting/firewall.
Không thu `docker inspect Config.Env`, `.env`, mật khẩu hay journal hành khách.

<!-- G8-TOOLS-BEGIN -->
```powershell
function Assert-G8([bool]$Ok,[string]$Message) { if (!$Ok) { throw $Message } }
function Save-G8([string]$Path,[string]$Text) {
    [IO.File]::WriteAllText($Path,($Text -replace "`r`n","`n"),[Text.UTF8Encoding]::new($false))
}
function Invoke-G8Collector {
    param(
        [ValidateSet('Fixture','Host')][string]$Mode='Fixture',
        [Parameter(Mandatory=$true)][string]$Root,
        [Parameter(Mandatory=$true)][ValidatePattern('^[a-z0-9-]+$')][string]$Phase,
        [string]$NodeId='', [string]$Backend='', [string]$Postgres='',
        [string]$DbUser='railway', [string]$Endpoints='', [string]$RepoRoot='',
        [string[]]$RequestIds=@(), $FixtureState=$null
    )
    $ErrorActionPreference='Stop'
    $directory=Join-Path ([IO.Path]::GetFullPath($Root)) $Phase
    Assert-G8 (!(Test-Path -LiteralPath $directory)) 'Collector refuses to overwrite a phase'
    New-Item -ItemType Directory -Force -Path $directory | Out-Null
    $errors=[Collections.Generic.List[string]]::new()
    $captured=[Collections.Generic.List[object]]::new()
    $started=[DateTime]::UtcNow.ToString('o')
    foreach ($id in $RequestIds) { Assert-G8 ($id -cmatch '^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$') 'Invalid requestId' }
    if ($Mode -eq 'Fixture') {
        Assert-G8 ($null -ne $FixtureState) 'Fixture collector requires explicit synthetic state'
        foreach ($number in 1..5) {
            Save-G8 (Join-Path $directory "node-$number.log") "FAKE_ONLY phase=$Phase nodeId=node-$number term=$($FixtureState.term) commitIndex=$($FixtureState.commit) lastApplied=$($FixtureState.commit) requestIds=$($RequestIds -join ',')`n"
        }
        Save-G8 (Join-Path $directory 'fixture-state.json') (ConvertTo-Json @{ mode='FAKE_ONLY_NOT_SQL'; state=$FixtureState } -Depth 8)
    } else {
        Assert-G8 ($NodeId -cmatch '^node-[1-5]$') 'Host collector requires assigned Node ID'
        foreach ($name in @($Backend,$Postgres,$DbUser)) { Assert-G8 ($name -cmatch '^[a-zA-Z0-9][a-zA-Z0-9_.-]*$') 'Explicit safe container/user names required' }
        Assert-G8 ($Backend -cne $Postgres -and $Endpoints -and (Test-Path -LiteralPath (Join-Path $RepoRoot 'scripts/select-leader.ps1'))) 'Missing endpoint map/repository or shared Backend+PG'
        function Capture-G8([string]$Name,[string]$Exe,[string[]]$Arguments,[int[]]$Allowed=@(0)) {
            $saved=$ErrorActionPreference; $ErrorActionPreference='Continue'
            try { $raw=& $Exe @Arguments 2>&1; $code=$LASTEXITCODE }
            catch { $raw=$_.Exception.Message; $code=1 }
            finally { $ErrorActionPreference=$saved }
            $text=($raw | ForEach-Object { $_.ToString() }) -join "`n"
            Save-G8 (Join-Path $directory $Name) $text
            $captured.Add([PSCustomObject]@{ file=$Name; command=$Exe; arguments=$Arguments; exit=$code; atUtc=[DateTime]::UtcNow.ToString('o') })
            if ($code -notin $Allowed) { $errors.Add("$Name actual exit=$code") }
            return $text
        }
        $null=Capture-G8 "$NodeId.log" docker @('logs','--timestamps','--tail','3000',$Backend)
        $null=Capture-G8 "$NodeId-postgres.log" docker @('logs','--timestamps','--tail','3000',$Postgres)
        foreach ($name in @($Backend,$Postgres)) {
            $null=Capture-G8 "$name-inspect.txt" docker @('inspect','--format','{{.Id}} image={{.Image}} status={{.State.Status}} mounts={{json .Mounts}}',$name)
        }
        $sql="BEGIN TRANSACTION READ ONLY; SELECT json_build_object('nodeId','$NodeId','term',(SELECT current_term FROM raft_meta WHERE singleton=1),'lastApplied',(SELECT last_applied FROM raft_apply_progress WHERE singleton=1),'seats',(SELECT json_agg(s) FROM (SELECT seat_id,status FROM seats WHERE trip_id='SE-001' ORDER BY seat_id) s),'active',(SELECT json_agg(t) FROM (SELECT trip_id,seat_id,count(*) FROM tickets WHERE status='ACTIVE' GROUP BY trip_id,seat_id ORDER BY trip_id,seat_id) t),'requests',(SELECT json_agg(r) FROM (SELECT request_id,state,reason_code,applied_log_index FROM request_results ORDER BY request_id) r)); COMMIT;"
        $null=Capture-G8 "$NodeId-sql.txt" docker @('exec',$Postgres,'psql','--no-psqlrc','--set','ON_ERROR_STOP=1','--username',$DbUser,'--dbname',"railway_node$($NodeId.Substring(5))",'--tuples-only','--no-align','--command',$sql)
        $null=Capture-G8 'status.json' powershell.exe @('-NoProfile','-NonInteractive','-File',(Join-Path $RepoRoot 'scripts/select-leader.ps1'),'-Endpoints',$Endpoints,'-AsJson','-Quiet') @(0,2,3)
        # A no-Leader/multiple-Leader observation is evidence to assess, never a quorum PASS.
    }
    $trace=[Collections.Generic.List[string]]::new()
    foreach ($id in $RequestIds) {
        $matches=@(Get-ChildItem -LiteralPath $directory -Filter 'node-*.log' | Select-String -Pattern $id -SimpleMatch)
        $trace.Add("mode=$Mode requestId=$id matchedLines=$($matches.Count)")
        foreach ($match in $matches) { $trace.Add("$([IO.Path]::GetFileName($match.Path)):$($match.LineNumber): $($match.Line)") }
    }
    Save-G8 (Join-Path $directory 'request-trace.txt') ($trace -join "`n")
    $code=if ($errors.Count) {2} else {0}
    Save-G8 (Join-Path $directory 'collector.json') (ConvertTo-Json @{ mode=$Mode; host=$env:COMPUTERNAME; nodeId=$NodeId; phase=$Phase; startedAtUtc=$started; finishedAtUtc=[DateTime]::UtcNow.ToString('o'); exit=$code; errors=@($errors); commands=@($captured); acceptance='NOT_EVALUATED' } -Depth 12)
    $sum=@(Get-ChildItem -LiteralPath $directory -File | Sort-Object Name | ForEach-Object { (Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash.ToLowerInvariant()+'  '+$_.Name })
    Save-G8 (Join-Path $directory 'checksums.sha256') (($sum -join "`n")+"`n")
    Write-Host "COLLECTOR mode=$Mode phase=$Phase exit=$code errors=$($errors -join ';') path=$directory; NOT_G8_ACCEPTANCE"
    return [PSCustomObject]@{ code=$code; path=$directory; mode=$Mode }
}
function Invoke-G8Rehearsal {
    param([string]$Root,[string]$ContractLog,[string]$ProofLog,[string]$Revision,[ValidateSet('None','BadConcurrency','NoRecovery')][string]$InjectFailure='None')
    $ErrorActionPreference='Stop'
    Assert-G8 ($Revision -cmatch '^[a-f0-9]{40}$') 'Explicit source revision required'
    Assert-G8 (!(Test-Path -LiteralPath $Root)) 'Rehearsal requires a fresh evidence root'
    New-Item -ItemType Directory -Force -Path $Root | Out-Null
    $events=[Collections.Generic.List[string]]::new()
    $ids=[Collections.Generic.List[string]]::new()
    $state=@{ mode='FAKE_REHEARSAL_NOT_RAFT'; leader='node-3'; term=8; commit=10; live=5; g02=0; g05=0; g07=0 }
    function Event-G8([string]$Text) { $line=[DateTime]::UtcNow.ToString('o')+' '+$Text; $events.Add($line); Write-Host $line }
    function Snapshot-G8([string]$Phase) {
        $result=Invoke-G8Collector -Root $Root -Phase $Phase -RequestIds @($ids) -FixtureState $state
        Assert-G8 ($result.code -eq 0) 'Fixture collector failed'
        Event-G8 "FAKE_SNAPSHOT phase=$Phase live=$($state.live)/5 term=$($state.term) commit=$($state.commit)"
    }
    $code=0
    try {
        Assert-G8 ((Get-Content -LiteralPath $ProofLog -Raw).Contains($Revision)) 'Fixture proof revision mismatch'
        Assert-G8 ((Get-Content -LiteralPath $ProofLog -Raw).Contains('CONTRACT_FIXTURES PASS')) 'Fixture runner did not PASS'
        Event-G8 "DRY_RUN source=$Revision proofSHA256=$((Get-FileHash $ProofLog -Algorithm SHA256).Hash); all fault/book state below FAKE_ONLY"
        Snapshot-G8 '00-baseline'
        $ids.Add([Guid]::NewGuid().ToString()); $state.g02=1; $state.commit++
        Event-G8 "G8-01 FAKE_BOOK G02 requestId=$($ids[-1]) outcome=CONFIRMED fixtureOnly=true (no TCP/DB G02)"
        Snapshot-G8 '01-book-g02'
        $text=Get-Content -LiteralPath $ContractLog -Raw
        $normal=[regex]::Match($text,'(?s)MODE=FAKE_TCP scenario=NORMAL.*?(?=MODE=FAKE_TCP scenario=|\z)').Value
        $rows=@([regex]::Matches($normal,'(?m)^client=\d+ requestId=([a-f0-9-]{36}).*?outcome=(\w+) reasonCode=(\w+)'))
        if ($InjectFailure -eq 'BadConcurrency') { $rows=@() }
        Assert-G8 ($rows.Count -eq 6 -and @($rows | ForEach-Object {$_.Groups[1].Value} | Sort-Object -Unique).Count -eq 6) 'Missing six distinct fixture requestIds'
        Assert-G8 (@($rows | Where-Object {$_.Groups[2].Value -eq 'CONFIRMED'}).Count -eq 1 -and @($rows | Where-Object {$_.Groups[2].Value -eq 'REJECTED' -and $_.Groups[3].Value -eq 'SEAT_ALREADY_BOOKED'}).Count -eq 5) 'Fixture concurrency verdict mismatch'
        foreach ($row in $rows) { $ids.Add($row.Groups[1].Value); Event-G8 ('G8-02 FAKE_TCP_EVIDENCE '+$row.Value) }
        $state.g05=1; $state.commit++
        Event-G8 'G8-02 fixture effect attached to rehearsal model; separate loopback test session, NOT one real cluster run'
        Snapshot-G8 '02-g05-concurrency'
        $oldLeader=$state.leader; $state.live=4; $state.leader='node-2'; $state.term++
        Event-G8 "G8-03 FAKE_KILL oldLeader=$oldLeader newLeader=$($state.leader); no real process stopped"
        Snapshot-G8 '03-kill-leader'
        $state.live=2; $before=$state.commit; $minorityId=[Guid]::NewGuid().ToString(); $ids.Add($minorityId)
        Event-G8 "G8-04 FAKE_BOOK G07 requestId=$minorityId live=2/5 outcome=UNKNOWN error=NO_QUORUM; model does not apply"
        Assert-G8 ($state.commit -eq $before -and $state.g07 -eq 0) 'Rehearsal advanced minority request before recovery'
        Snapshot-G8 '04-two-of-five'
    } catch { $code=1; Event-G8 "FAIL $($_.Exception.Message)" }
    finally {
        try {
            if ($InjectFailure -eq 'NoRecovery') { throw 'INJECTED recovery failure' }
            $state.live=5
            Snapshot-G8 '05-recovery'
            Event-G8 "G8-05 FAKE_RECOVERY 5/5; fixtureEffects G02=$($state.g02) G05=$($state.g05); no real catch-up/SQL assertion"
        } catch { $code=1; Event-G8 "FAIL recovery: $($_.Exception.Message)" }
        Event-G8 "FINAL rehearsalExit=$code; G8_LIVE=NOT_RUN; any fixture PASS is NOT real acceptance"
        Save-G8 (Join-Path $Root 'rehearsal.log') (($events -join "`n")+"`n")
    }
    return $code
}
```
<!-- G8-TOOLS-END -->

Các file Fixture được ghi rõ `FAKE_ONLY`; không đưa vào cột SQL/log thật. Collector Host trả
`code=2` nếu một command thu thập lỗi, vẫn giữ log còn lại và JSON lỗi. `code=0` chỉ là thu thập
command, phải kiểm nội dung và tính đủ: 5 node folders, status, SQL, volume IDs, request trace,
commit/apply, screenshot nếu có. Không suy từ exit 0 ra quorum, 10 ghế hoặc G8 PASS.

Ví dụ collector live, chạy trên **từng host đúng Node** và thay mọi biến bằng dữ liệu thực:

```powershell
$collected = Invoke-G8Collector -Mode Host -Root $run -Phase 'g8-03-node-N-before-kill' `
  -NodeId $assignedNode -Backend $backendContainer -Postgres $pgContainer -DbUser $dbUser `
  -Endpoints $endpoints -RepoRoot (Get-Location).Path -RequestIds $requestIds
# Lưu code; FAIL/BLOCKED vẫn thực hiện recovery cho mọi node đã dừng.
$collected.code
```

Không dùng `node-N` nguyên văn: `NodeId` thật phải node-1..node-5, phase hợp lệ chỉ chữ thường/số/gạch ngang.
Nếu schema/dbname khác baseline, phối hợp TV2 trước; không đổi SQL hay reset DB tùy tiện.

## 4. Chạy lại dry-run độc lập, không đợi nhóm tập trung

Các lệnh dưới đây không gửi BOOK đến backend thật và không dừng Node. G02 là fixture tại bộ nhớ;
G05 dùng **ConcurrentBookingRunner loopback TCP thật với fake server**; fault/SQL là mô phỏng.
Đây là rehearsal phối hợp các fixture riêng, không phải một phiên Raft end-to-end.

```powershell
cd D:\HTPT
$run = Join-Path $env:TEMP ('railway-g8-'+[Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $run | Out-Null
$rc = (git rev-parse HEAD).Trim()
# Set JAVA_HOME và MavenPath theo toolchain sẵn có; không dùng Java 8 mặc định của máy.
.\scripts\g5-acceptance.ps1 -Mode DryRun -MavenPath $mavenPath `
  -OutputDirectory "$run\g5" -ResultLog "$run\g5.log"
if ($LASTEXITCODE -ne 0) { throw 'G5 fixtures failed; keep raw logs' }
.\scripts\g6-lan-fault.ps1 -Mode DryRun -OutputDirectory "$run\g6" -ResultLog "$run\g6.log"
if ($LASTEXITCODE -ne 0) { throw 'G6 rehearsal failed; keep raw logs' }

# Load EXACT fenced tools block above into this session (no third tracked script):
$doc = Get-Content docs/implementation/final-demo-checklist.md -Raw -Encoding UTF8
$block = [regex]::Match($doc,'(?s)<!-- G8-TOOLS-BEGIN -->\s*```powershell\s*(.*?)\s*```\s*<!-- G8-TOOLS-END -->')
if (!$block.Success) { throw 'Missing G8 tools block' }
. ([scriptblock]::Create($block.Groups[1].Value))
$result = Invoke-G8Rehearsal -Root "$run\sequence" -ContractLog "$run\g5\contract-fixtures.log" `
  -ProofLog "$run\g5.log" -Revision $rc
if ($result -ne 0) { throw "Rehearsal failed: $result; logs retained at $run" }
```

Đọc/review code block trước khi load; đây là mã của repository, không tải mã ngoài. Chạy lại vào
Root mới; collector từ chối ghi đè phase cũ. Kiểm negative control `-InjectFailure BadConcurrency`
và `NoRecovery` vào hai Root khác: đều phải trả 1, không được báo rehearsal PASS khi input/recovery lỗi.

## 5. Gom evidence, lỗi và quyết định nghiệm thu

- Mỗi case ghi `runId, phase, startedAtUtc, faultAtUtc, finishedAtUtc, source/image/client SHA,
  requestId, expected, actual, PASS/FAIL/BLOCKED/NOT_RUN, owner, PR, evidence paths`.
- Trước/sau mỗi fault giữ raw Node logs + PG logs, status, SQL read-only và image/volume IDs;
  grep requestId bằng `Select-String -SimpleMatch`, không dùng regex để đoán UUID.
- G02/G05: kiểm count ACTIVE, request_results, term/log index/commit/applied; G07: SQL trong
  **cửa sổ còn 2/5**, phân biệt phản hồi trễ và commit sau recovery. So sánh DB sau cùng applied state.
- P0: double booking, xác nhận ghi mới thiếu quorum, mất dữ liệu đã CONFIRMED, recovery sai/không có
  progress sau deadline. Giao TV2/TV4/TV5 đúng lớp; lỗi frame/endpoint TV3; journal/UI TV1; runner/collector TV6.
  Ghi lỗi đã quan sát riêng với điều kiện chưa đo; không tạo bug P0 chỉ vì thiếu môi trường.
- Chỉ chuyển G8 live sang PASS sau khi đủ 5 Node thật, đủ case/assertion/evidence, không còn lỗi cản
  nghiệm thu và nhóm review. Demo LAN cần sáu laptop thật; Docker một máy không thay được chứng minh LAN.
- Thu log trước khi stop cuối phiên; khôi phục Node/fault đã tạo, giữ volume và journal cần truy vấn;
  ghi mọi lỗi cleanup. Không tạo tag/phát hành từ rehearsal.

Kết quả thực chạy, giới hạn và lý do KHÔNG ĐẠT: [final-report.md](../../artifacts/evidence/D30/final-report.md).
