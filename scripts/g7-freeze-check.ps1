<#
.SYNOPSIS
    TV6-D28: verify a frozen D27 snapshot and report G7 blockers; never create a tag.
.DESCRIPTION
    Default Verify is read-only except Maven target/ and TEMP output. SourcePath
    must be a clean checkout of CandidateRevision. EvidencePath is the D27 CSV;
    the acceptance harness overlay is checked separately by TrustedHarnessPath.
    Selects the LATEST run for this candidate, never an older PASS over a newer
    incomplete/failed run. Requires exactly AC01-AC10, real evidence and one hash.
    An explicit conditional-regression warning remains a release blocker.

    -Build runs mvn -B -ntp verify, records actual exit/reports and hashes all five
    JARs. Without -Build, build is NOT_RUN and release is blocked. Unit/fixture
    test success and a real Docker acceptance CSV do not certify physical G6.

    Optional ApprovalsPath is an offline review receipt, NOT inferred from merges:
    {"candidate":"<SHA>","reviews":[five objects with owner TV1..TV5, pr,
    approved:true, reviewer, reviewedAtUtc, evidence:<file>, sha256:<file hash>],
    "g6":{"status":"PASS","candidate":"<SHA>",
    "environment":"PHYSICAL_LAN_6_LAPTOP","reviewer":"...",
    "reviewedAtUtc":"...Z","evidence":"<file>","sha256":"<hash>"}}
    Receipt paths are relative to the receipt file or absolute. The operator must
    provide genuine review/acceptance records; a local flag is not a GitHub review.
    The script verifies receipt structure and file hashes, not remote provenance.
    Even a clean checklist does NOT publish/tag/merge or certify the reviewers.

    Exit 0 = all supplied checks pass (SelfTest fixtures or readiness checklist);
    1 = malformed evidence/source mismatch/build failure;
    2 = missing evidence, conditional blocker, build NOT_RUN or missing reviews/G6.
.EXAMPLE
    .\scripts\g7-freeze-check.ps1 -Mode SelfTest
.EXAMPLE
    .\scripts\g7-freeze-check.ps1 -SourcePath <clean-D27-checkout> -CandidateRevision <40-char-SHA> -Build -MavenPath <mvn.cmd> -JavaHome <JDK>
.NOTES
    Only D28 script/baseline verification is submitted independently. G7 release
    remains KHONG_DAT until genuine acceptance and TV1-TV5 D28 PR reviews exist.
    Default output is a new TEMP directory. No Docker, DB or firewall mutations.
#>
[CmdletBinding()]
param(
    [ValidateSet('Verify','SelfTest')][string]$Mode='Verify',
    [string]$SourcePath='',
    [ValidatePattern('^$|^[0-9a-f]{40}$')][string]$CandidateRevision='',
    [string]$EvidencePath='',
    [string]$TrustedHarnessPath='',
    [string]$ApprovalsPath='',
    [switch]$Build,
    [string]$MavenPath='mvn',
    [string]$JavaHome='',
    [string]$OutputDirectory='',
    [string]$ResultLog=''
)
$ErrorActionPreference='Stop'
$repo=(Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
if (!$SourcePath) { $SourcePath=$repo }
if (!$EvidencePath) { $EvidencePath=Join-Path $repo 'artifacts/evidence/D27/acceptance-results.csv' }
if (!$TrustedHarnessPath) { $TrustedHarnessPath=Join-Path $repo 'integration-tests/src/test/java/vn/nhom6/railway/tests/AcceptanceSuiteTest.java' }
if (!$OutputDirectory) { $OutputDirectory=Join-Path ([IO.Path]::GetTempPath()) ('railway-g7-'+[Guid]::NewGuid().ToString('N')) }
$OutputDirectory=[IO.Path]::GetFullPath($OutputDirectory)
if (!$ResultLog) { $ResultLog=Join-Path $OutputDirectory 'result.log' }
$ResultLog=[IO.Path]::GetFullPath($ResultLog)
$utf8=[Text.UTF8Encoding]::new($false)
$log=[Collections.Generic.List[string]]::new()
$checks=[Collections.Generic.List[object]]::new()
$acs=@(1..10 | ForEach-Object { 'AC{0:00}' -f $_ })

function Log([string]$Message) { $line=[DateTime]::UtcNow.ToString('o')+' '+$Message; $log.Add($line); Write-Host $line }
function Require([bool]$Condition,[string]$Reason) { if (!$Condition) { throw $Reason } }
function Check([string]$Id,[string]$Status,[string]$Reason,[string]$Owner='TV6') {
    $checks.Add([PSCustomObject]@{ id=$Id; status=$Status; reason=$Reason; owner=$Owner })
    $label=if ($Status -eq 'PASS') {'DAT'} else {'KHONG_DAT'}
    Log "$Id $label status=$Status owner=$Owner reason=$Reason"
}
function Tool([string]$Exe,[string[]]$Arguments) {
    $saved=$ErrorActionPreference; $ErrorActionPreference='Continue'
    try { $raw=& $Exe @Arguments 2>&1; $code=$LASTEXITCODE } finally { $ErrorActionPreference=$saved }
    $text=($raw | ForEach-Object { $_.ToString() }) -join "`n"
    Require ($code -eq 0) "Command failed exit=$code : $Exe $($Arguments -join ' ')`n$text"
    return $text.Trim()
}
function Case-Time([string]$Value) {
    Require ($Value -match 'Z$') 'Evidence timestamps must be UTC'
    $normalized=$Value -replace '(\.\d{7})\d+(Z)$','$1$2'
    return [DateTimeOffset]::Parse($normalized,[Globalization.CultureInfo]::InvariantCulture)
}

function Inspect-Matrix([object[]]$Rows,[string]$Candidate,[string]$HarnessHash) {
    $errors=[Collections.Generic.List[string]]::new(); $blockers=[Collections.Generic.List[string]]::new()
    $selected=@(); $selectedId=''; $groups=@()
    if (!$Rows.Count) { $blockers.Add('Acceptance CSV is empty') }
    foreach ($row in $Rows) {
        try {
            foreach ($field in @('run_id','phase','baseline_sha','candidate_pr','harness_sha','environment','started_at_utc','finished_at_utc','test_id','input','expected','actual','status','nghiem_thu','owner','evidence','exit_code')) {
                Require ($row.PSObject.Properties[$field] -and ![string]::IsNullOrWhiteSpace([string]$row.$field)) "Missing CSV field $field"
            }
            Require ($row.test_id -cin $acs) 'Unknown AC ID'
            Require ($row.status -cin @('PASS','FAIL','BLOCKED')) 'Unknown status'
            Require ($row.phase -cin @('BASELINE','RETEST')) 'Unknown acceptance phase'
            Require ($row.baseline_sha -cmatch '^[0-9a-f]{40}$' -and $row.harness_sha -cmatch '^[0-9a-f]{64}$') 'Invalid candidate/harness hash'
            $start=Case-Time $row.started_at_utc; $end=Case-Time $row.finished_at_utc
            Require ($end -ge $start) 'End time precedes start'
            $expected=if ($row.status -ceq 'PASS') {'DAT'} else {'KHONG_DAT'}
            Require ($row.nghiem_thu -ceq $expected) 'Status and acceptance label disagree'
            $expectedCode=if ($row.status -ceq 'PASS') {'0'} elseif ($row.status -ceq 'FAIL') {'1'} else {'2'}
            Require ($row.exit_code -ceq $expectedCode) 'Status and case exit code disagree'
            if ($row.status -cne 'PASS') { Require ($row.priority -cin @('P0','P1') -and ![string]::IsNullOrWhiteSpace($row.issue_id)) 'Negative case needs priority, issue and owner' }
        } catch { $errors.Add("row=$($row.test_id) run=$($row.run_id): $($_.Exception.Message)") }
    }
    foreach ($group in @($Rows | Group-Object run_id)) {
        $members=@($group.Group)
        foreach ($field in @('phase','baseline_sha','candidate_pr','harness_sha','environment')) {
            if (@($members.$field | Sort-Object -Unique).Count -ne 1) { $errors.Add("Run $($group.Name) mixes $field") }
        }
        if ($members[0].baseline_sha -ceq $Candidate) {
            $latest=[DateTimeOffset]::MinValue
            foreach ($row in $members) { try { $time=Case-Time $row.finished_at_utc; if ($time -gt $latest) {$latest=$time} } catch {} }
            $groups+= [PSCustomObject]@{ id=$group.Name; rows=$members; latest=$latest }
        }
    }
    if (!$groups.Count) { $blockers.Add('No acceptance run matches the frozen candidate') }
    else {
        $chosen=@($groups | Sort-Object latest -Descending)[0]
        $selected=@($chosen.rows); $selectedId=$chosen.id
        if ($selected.Count -ne 10 -or (@($selected.test_id | Sort-Object -Unique) -join ',') -cne ($acs -join ',')) {
            $blockers.Add('Latest matching run is incomplete/duplicate; older PASS is NOT substituted')
        }
        if (@($selected | Where-Object status -cne 'PASS').Count) { $blockers.Add('Latest matching run contains FAIL/BLOCKED') }
        if (@($selected | Where-Object environment -cne 'REAL_DOCKER_5_NODE_NOT_PHYSICAL_LAN').Count) { $blockers.Add('Latest run is not the supported real five-node evidence environment') }
        if (@($selected | Where-Object harness_sha -cne $HarnessHash).Count) { $blockers.Add('Acceptance overlay hash does not match the trusted D27 harness') }
        foreach ($row in $selected) {
            if ($row.actual -match 'CONDITIONAL_REGRESSION_NOT_CLOSED') { $blockers.Add("$($row.test_id): D27-P0-DOCKER-REJOIN-CATCHUP condition not closed; owner TV3/TV4") }
        }
    }
    return [PSCustomObject]@{ errors=$errors; blockers=$blockers; selected=$selected; run=$selectedId; historyRows=$Rows.Count }
}

function Receipt-Problems($Receipt,[string]$Candidate) {
    $problems=[Collections.Generic.List[string]]::new()
    if (!$Receipt -or $Receipt.candidate -cne $Candidate) { $problems.Add('D28 review receipt missing or candidate mismatch'); return ,$problems }
    $reviews=@($Receipt.reviews)
    if ($reviews.Count -ne 5 -or (@($reviews.owner | Sort-Object -Unique) -join ',') -cne 'TV1,TV2,TV3,TV4,TV5') {
        $problems.Add('Need exactly one D28 PR approval record from each TV1-TV5')
    }
    foreach ($review in $reviews) {
        if ($review.approved -isnot [bool] -or !$review.approved -or [string]::IsNullOrWhiteSpace($review.pr) -or [string]::IsNullOrWhiteSpace($review.reviewer)) {
            $problems.Add("Review not approved/identified: $($review.owner)")
        }
        try { $null=Case-Time $review.reviewedAtUtc } catch { $problems.Add("Invalid review date: $($review.owner)") }
    }
    if (!$Receipt.g6 -or $Receipt.g6.status -cne 'PASS' -or $Receipt.g6.candidate -cne $Candidate -or
        $Receipt.g6.environment -cne 'PHYSICAL_LAN_6_LAPTOP' -or [string]::IsNullOrWhiteSpace($Receipt.g6.reviewer)) {
        $problems.Add('Real G6 acceptance receipt for this candidate is missing; Docker PASS is not physical LAN PASS')
    }
    try { $null=Case-Time $Receipt.g6.reviewedAtUtc } catch { $problems.Add('G6 acceptance date missing/invalid') }
    return ,$problems
}

function Verify-Receipts([string]$Candidate) {
    if (!$ApprovalsPath) {
        Check 'D28_PR_REVIEWS' 'BLOCKED' 'Thieu bien ban duyet PR TV1-TV5-D28 cho dung candidate; merge commit/docs khong thay the approval' 'TV1-TV5, truong nhom'
        Check 'G6_REAL_ACCEPTANCE' 'BLOCKED' 'Chua co minh chung nghiem thu LAN 6 laptop cho candidate; KHONG DAT G7' 'Ca nhom'
        return
    }
    $full=(Resolve-Path -LiteralPath $ApprovalsPath).Path
    $receipt=Get-Content -LiteralPath $full -Raw -Encoding UTF8 | ConvertFrom-Json
    $problems=Receipt-Problems $receipt $Candidate
    foreach ($reason in $problems) { Check 'REVIEW_RECEIPT' 'BLOCKED' $reason 'TV1-TV5, truong nhom' }
    foreach ($record in @($receipt.reviews)+@($receipt.g6)) {
        if (!$record) { continue }
        try {
            Require ($record.sha256 -cmatch '^[a-fA-F0-9]{64}$' -and ![string]::IsNullOrWhiteSpace($record.evidence)) 'Missing receipt file/hash'
            $path=if ([IO.Path]::IsPathRooted($record.evidence)) { $record.evidence } else { Join-Path (Split-Path -Parent $full) $record.evidence }
            Require ((Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash -eq $record.sha256) 'Receipt evidence hash mismatch'
            Check 'RECEIPT_FILE' 'PASS' "File/hash checked for $($record.owner); offline provenance still requires group review" 'Truong nhom'
        } catch { Check 'RECEIPT_FILE' 'BLOCKED' $_.Exception.Message 'Truong nhom' }
    }
    if (!$problems.Count) { Check 'REVIEW_RECEIPT_SCHEMA' 'PASS' 'Five offline approval records and G6 record supplied; not independently authenticated against GitHub' 'Truong nhom' }
}

function Verify-Build([string]$Source) {
    if (!$Build) { Check 'D27_BUILD_VERIFY' 'BLOCKED' 'Build NOT_RUN; rerun with -Build, MavenPath and compatible JavaHome'; return }
    $previousJava=$env:JAVA_HOME
    try {
        if ($JavaHome) { $env:JAVA_HOME=(Resolve-Path -LiteralPath $JavaHome).Path }
        $java=if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin/java.exe' } else { (Get-Command java -ErrorAction Stop).Source }
        $version=Tool $java @('-version'); Log "JAVA=$version"
        [xml]$pom=Get-Content -LiteralPath (Join-Path $Source 'pom.xml') -Raw
        $release=[int]$pom.project.properties.'maven.compiler.release'
        $match=[regex]::Match($version,'version\s+"(\d+)')
        Require ($match.Success -and [int]$match.Groups[1].Value -ge $release) "Source POM needs JDK >= $release; set JavaHome"
        $maven=if (Test-Path -LiteralPath $MavenPath -PathType Leaf) { (Resolve-Path -LiteralPath $MavenPath).Path } else { (Get-Command $MavenPath -ErrorAction Stop).Source }
        $buildLog=Join-Path $OutputDirectory 'maven-verify.log'
        Log "COMMAND cwd=$Source : $maven -B -ntp verify"
        $started=[DateTime]::UtcNow
        Push-Location $Source
        $saved=$ErrorActionPreference; $ErrorActionPreference='Continue'
        try { & $maven -B -ntp verify *> $buildLog; $code=$LASTEXITCODE }
        finally { $ErrorActionPreference=$saved; Pop-Location }
        Log "BUILD_ACTUAL_EXIT=$code log=$buildLog"
        $raw=[IO.File]::ReadAllText($buildLog)
        Log "MAVEN_RAW_BEGIN`n$raw`nMAVEN_RAW_END"
        if ($code -ne 0) { Check 'D27_BUILD_VERIFY' 'FAIL' "mvn verify actual exit=$code; inspect raw output above" 'TV6 va owner module bi loi'; return }
        $tests=0; $skips=0; $failures=0; $reports=0
        foreach ($module in @('shared','backend-node','desktop-client','desktop-monitor','integration-tests')) {
            $reportDir=Join-Path $Source "$module/target/surefire-reports"
            foreach ($file in @(Get-ChildItem -LiteralPath $reportDir -Filter 'TEST-*.xml' -ErrorAction SilentlyContinue | Where-Object { $_.LastWriteTimeUtc -ge $started.AddSeconds(-2) })) {
                [xml]$xml=Get-Content -LiteralPath $file.FullName -Raw
                $reports++; $tests+=[int]$xml.testsuite.tests; $skips+=[int]$xml.testsuite.skipped
                $failures+=[int]$xml.testsuite.failures+[int]$xml.testsuite.errors
            }
            $jar=Join-Path $Source "$module/target/$module-$($pom.project.version).jar"
            Require (Test-Path -LiteralPath $jar -PathType Leaf) "Missing packaged JAR: $module"
            Log "ARTIFACT module=$module SHA256=$((Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash)"
        }
        Require ($reports -gt 0 -and $tests -gt $skips -and $failures -eq 0) 'Missing fresh test reports or failed unit/fixture tests'
        Check 'D27_BUILD_VERIFY' 'PASS' "mvn verify exit=0; freshReports=$reports tests=$tests skipped=$skips errorsFailures=$failures; five JAR hashes recorded; skipped/live tests NOT claimed"
    } catch { Check 'D27_BUILD_VERIFY' 'FAIL' $_.Exception.Message 'TV6, owner module' }
    finally { $env:JAVA_HOME=$previousJava }
}

function Self-Tests {
    $candidate='a'*40; $hash='b'*64
    $fixture=@(1..10 | ForEach-Object { [PSCustomObject]@{ run_id='fixture'; phase='RETEST'; baseline_sha=$candidate; candidate_pr='SELFTEST_ONLY'; harness_sha=$hash;
        environment='REAL_DOCKER_5_NODE_NOT_PHYSICAL_LAN'; started_at_utc='2026-11-29T00:00:00Z'; finished_at_utc='2026-11-29T00:00:01Z'; test_id=('AC{0:00}' -f $_);
        input='SELFTEST_ONLY'; expected='fixture'; actual='fixture'; status='PASS'; nghiem_thu='DAT'; owner='TV6'; evidence='SELFTEST_ONLY'; exit_code='0'; priority='NONE'; issue_id='' } })
    $passed=[Collections.Generic.List[string]]::new()
    function Clone-Rows($Rows) { return ,(ConvertFrom-Json -InputObject (ConvertTo-Json -InputObject $Rows -Depth 8)) }
    function Test-Model([string]$Name,$Rows,[bool]$Errors,[bool]$Blocks) {
        $model=Inspect-Matrix $Rows $candidate $hash
        Require (($model.errors.Count -gt 0) -eq $Errors -and ($model.blockers.Count -gt 0) -eq $Blocks) "Unexpected matrix verdict: $Name"
        $passed.Add($Name); Log "SELFTEST PASS $Name (synthetic fixture, not acceptance)"
        return $model
    }
    $null=Test-Model 'complete real-mode schema' $fixture $false $false
    $null=Test-Model 'missing AC' $fixture[0..8] $false $true
    $null=Test-Model 'duplicate AC' ($fixture+@($fixture[0])) $false $true
    $partial=(Clone-Rows $fixture)[0]; $partial.run_id='new-partial'; $partial.finished_at_utc='2026-11-29T00:00:03Z'
    $model=Test-Model 'newer incomplete blocks older PASS' ($fixture+@($partial)) $false $true
    Require ($model.run -eq 'new-partial') 'Older PASS incorrectly selected'
    $copy=Clone-Rows $fixture; $copy[0].status='FAIL'; $copy[0].nghiem_thu='KHONG_DAT'; $copy[0].exit_code='1'; $copy[0].priority='P0'; $copy[0].issue_id='FIXTURE-FAIL'
    $null=Test-Model 'latest FAIL' $copy $false $true
    $copy=Clone-Rows $fixture; $copy[0].actual='CONDITIONAL_REGRESSION_NOT_CLOSED'
    $null=Test-Model '10 PASS never hides conditional regression' $copy $false $true
    $copy=Clone-Rows $fixture; foreach ($row in $copy) {$row.environment='FAKE_TCP'}
    $null=Test-Model 'fake cannot replace real matrix' $copy $false $true
    $copy=Clone-Rows $fixture; foreach ($row in $copy) {$row.baseline_sha='c'*40}
    $null=Test-Model 'stale candidate' $copy $false $true
    $copy=Clone-Rows $fixture; $copy[0].baseline_sha='c'*40
    $null=Test-Model 'mixed candidate in run' $copy $true $true
    $copy=Clone-Rows $fixture; $copy[0].harness_sha='c'*64
    $null=Test-Model 'mixed harness in run' $copy $true $true
    $copy=Clone-Rows $fixture; $copy[0].actual=''
    $null=Test-Model 'empty actual' $copy $true $false
    $copy=Clone-Rows $fixture; $copy[0].finished_at_utc='2026-11-28T23:59:59Z'
    $null=Test-Model 'invalid chronology' $copy $true $false
    $copy=Clone-Rows $fixture; $copy[0].nghiem_thu='KHONG_DAT'
    $null=Test-Model 'status acceptance disagreement' $copy $true $false
    $old=(Clone-Rows $fixture)[0]; $old.run_id='older-failure'; $old.phase='BASELINE'; $old.status='FAIL'; $old.nghiem_thu='KHONG_DAT'; $old.exit_code='1'; $old.priority='P0'; $old.issue_id='FIXTURE-OLD'; $old.finished_at_utc=$old.started_at_utc
    $null=Test-Model 'old failure superseded by matching new run' (@($old)+$fixture) $false $false
    $copy=Clone-Rows $fixture; $copy[0].input="line1,`"quoted`"`nline2"
    $path=Join-Path $OutputDirectory 'csv-fixture.csv'; $copy | Export-Csv -LiteralPath $path -NoTypeInformation -Encoding UTF8
    $roundtrip=@(Import-Csv -LiteralPath $path -Encoding UTF8)
    Require ($roundtrip[0].input -ceq $copy[0].input) 'CSV multiline was corrupted'
    $null=Test-Model 'real CSV quoted multiline roundtrip' $roundtrip $false $false
    Require ((Receipt-Problems $null $candidate).Count -gt 0) 'Missing review receipt accepted'; $passed.Add('missing approvals')
    $receipt=[PSCustomObject]@{ candidate=$candidate; reviews=@(1..5 | ForEach-Object { [PSCustomObject]@{ owner="TV$_"; pr='SELFTEST_ONLY'; approved=$true; reviewer='fixture'; reviewedAtUtc='2026-11-29T00:00:00Z' } });
        g6=[PSCustomObject]@{ status='PASS'; candidate=$candidate; environment='PHYSICAL_LAN_6_LAPTOP'; reviewer='fixture'; reviewedAtUtc='2026-11-29T00:00:00Z' } }
    Require ((Receipt-Problems $receipt $candidate).Count -eq 0) 'Valid receipt schema failed'; $passed.Add('receipt schema only')
    $copy=ConvertFrom-Json -InputObject (ConvertTo-Json $receipt -Depth 8); $copy.reviews[0].approved='true'
    Require ((Receipt-Problems $copy $candidate).Count -gt 0) 'String approval accepted'; $passed.Add('boolean approval required')
    $copy=ConvertFrom-Json -InputObject (ConvertTo-Json $receipt -Depth 8); $copy.reviews[0].owner='TV2'
    Require ((Receipt-Problems $copy $candidate).Count -gt 0) 'Duplicate reviewer owner accepted'; $passed.Add('five distinct owners required')
    $copy=ConvertFrom-Json -InputObject (ConvertTo-Json $receipt -Depth 8); $copy.g6.environment='REAL_DOCKER_5_NODE_NOT_PHYSICAL_LAN'
    Require ((Receipt-Problems $copy $candidate).Count -gt 0) 'Docker substituted for physical G6'; $passed.Add('G6 physical evidence required')
    $copy=ConvertFrom-Json -InputObject (ConvertTo-Json $receipt -Depth 8); $copy.candidate='c'*40
    Require ((Receipt-Problems $copy $candidate).Count -gt 0) 'Stale approvals accepted'; $passed.Add('approval candidate binding')
    Log "SELFTEST PASS count=$($passed.Count); all data synthetic; build, owner reviews, G6 and G7 NOT_RUN in SelfTest"
}

$exitCode=0
try {
    New-Item -ItemType Directory -Force -Path $OutputDirectory | Out-Null
    Log "TV6-D28 mode=$Mode; checkerSHA256=$((Get-FileHash -LiteralPath $PSCommandPath -Algorithm SHA256).Hash); NO_TAG_CREATION"
    if ($Mode -eq 'SelfTest') { Self-Tests }
    else {
        $SourcePath=(Resolve-Path -LiteralPath $SourcePath).Path
        $head=Tool 'git' @('-C',$SourcePath,'rev-parse','HEAD')
        if (!$CandidateRevision) { $CandidateRevision=$head }
        Log "CANDIDATE=$CandidateRevision SOURCE=$SourcePath EVIDENCE=$EvidencePath"
        Require ($head -ceq $CandidateRevision) 'Source HEAD does not match CandidateRevision'
        $status=Tool 'git' @('-C',$SourcePath,'status','--porcelain','--untracked-files=normal')
        if ($status) { Check 'SOURCE_CLEAN' 'BLOCKED' "Snapshot has local changes: $status" }
        else { Check 'SOURCE_CLEAN' 'PASS' 'Tracked/untracked source clean before build' }
        foreach ($path in @('pom.xml','docs/specs/03-CONTRACTS.md','docs/specs/04-RAFT.md','docs/specs/05-BOOKING-DATABASE.md','database/migration/V1__schema.sql','database/migration/V2__seed.sql','docker/lan.yml')) {
            Log "SOURCE_FILE $path SHA256=$((Get-FileHash -LiteralPath (Join-Path $SourcePath $path) -Algorithm SHA256).Hash)"
        }
        Log "ACCEPTANCE_CSV_SHA256=$((Get-FileHash -LiteralPath $EvidencePath -Algorithm SHA256).Hash)"
        $trusted=(Get-FileHash -LiteralPath $TrustedHarnessPath -Algorithm SHA256).Hash.ToLowerInvariant()
        Log "TRUSTED_D27_HARNESS_OVERLAY_SHA256=$trusted (separate from production candidate source)"
        $rows=@(Import-Csv -LiteralPath $EvidencePath -Encoding UTF8)
        $matrix=Inspect-Matrix $rows $CandidateRevision $trusted
        foreach ($reason in $matrix.errors) { Check 'MATRIX_INTEGRITY' 'FAIL' $reason }
        if (!$matrix.errors.Count) { Check 'MATRIX_INTEGRITY' 'PASS' "CSV parsed rows=$($matrix.historyRows); candidate/date/status/owner metadata checked" }
        Log "SELECTED_RUN=$($matrix.run) count=$($matrix.selected.Count)"
        foreach ($row in $matrix.selected) { Log "CASE $($row.test_id) status=$($row.status) phase=$($row.phase) candidate=$($row.baseline_sha) PR=$($row.candidate_pr) finished=$($row.finished_at_utc)" }
        foreach ($reason in $matrix.blockers) { Check 'ACCEPTANCE_BLOCKER' 'BLOCKED' $reason 'TV3/TV4 (conditional regression), TV6 (evidence)' }
        if ($matrix.selected.Count -eq 10 -and @($matrix.selected | Where-Object status -cne 'PASS').Count -eq 0 -and !$matrix.errors.Count) {
            Check 'D27_RECORDED_ACCEPTANCE' 'PASS' 'Selected candidate recorded 10/10 real Docker cases; conditional blockers are kept separately; NOT physical LAN acceptance'
        }
        Verify-Build $SourcePath
        $after=Tool 'git' @('-C',$SourcePath,'status','--porcelain','--untracked-files=normal')
        if ($after -cne $status -or (Tool 'git' @('-C',$SourcePath,'rev-parse','HEAD')) -cne $head) { Check 'SOURCE_AFTER_BUILD' 'FAIL' 'Source changed during verification' }
        else { Check 'SOURCE_AFTER_BUILD' 'PASS' 'Candidate and source status unchanged by verification' }
        Verify-Receipts $CandidateRevision
        if (@($checks | Where-Object status -eq 'FAIL').Count) { $exitCode=1 }
        elseif (@($checks | Where-Object status -eq 'BLOCKED').Count) { $exitCode=2 }
    }
} catch { $exitCode=1; Check 'CHECKER_INPUT_OR_RUNTIME' 'FAIL' $_.Exception.Message }
finally {
    Log "FINAL mode=$Mode exit=$exitCode; baseline/script verification is separate from G7. Any FAIL/BLOCKED means G7 KHONG_DAT; no release tag was created."
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $ResultLog) | Out-Null
    [IO.File]::WriteAllLines($ResultLog,$log,$utf8)
    [IO.File]::WriteAllText((Join-Path $OutputDirectory 'checklist.json'),(ConvertTo-Json -InputObject @($checks) -Depth 8),$utf8)
    Write-Host "Evidence=$ResultLog"
}
exit $exitCode
