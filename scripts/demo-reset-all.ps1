<#
.SYNOPSIS
    TV6-D29: offline candidate bundle, checksums and isolated demo lifecycle.
.DESCRIPTION
    Plan is the default; Start/Stop/Reset need -Execute. Reset stops ALL five
    backends and databases, then creates a NEW project with five fresh volumes.
    Old volumes and client journals are preserved. Never use Reset for recovery.
    Package exports a Git snapshot, D29 tooling overlay and locally cached images;
    it never builds/pulls, creates a release tag or claims G7/LAN acceptance.
    ClientZip/ClientSha256/ClientRevision and MonitorDirectory are optional handoffs.
    Missing components produce an INCOMPLETE bundle and exit 2, not a false PASS.
    Exit: 0 requested operation passed; 1 invalid input/command/checksum failure;
    2 incomplete offline package. SelfTest uses synthetic files/fake Docker only.
#>
[CmdletBinding()]
param(
    [ValidateSet('Plan','Start','Stop','Reset','Package','Checksums','Verify','SelfTest')]
    [string]$Action='Plan',
    [string]$BundlePath='',
    [ValidatePattern('^$|^[a-f0-9]{40}$')][string]$CandidateRevision='',
    [string]$BackendImage='',
    [string]$PostgresImage='postgres:16-alpine',
    [string]$ClientZip='', [string]$ClientSha256='', [string]$ClientRevision='',
    [string]$MonitorDirectory='',
    [string]$Project='railway-demo-d29', [string]$NextProject='',
    [switch]$Execute,
    [string]$ChecksumRoot='', [string]$ManifestPath='',
    [string]$ResultLog=''
)
$ErrorActionPreference='Stop'
$repo=(Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$utf8=[Text.UTF8Encoding]::new($false)
$lines=[Collections.Generic.List[string]]::new()
$exitCode=0
if (!$ResultLog) { $ResultLog=Join-Path ([IO.Path]::GetTempPath()) ('railway-d29-'+[Guid]::NewGuid().ToString('N')+'.log') }
Add-Type -AssemblyName System.IO.Compression.FileSystem
function Log([string]$Text) { $line=[DateTime]::UtcNow.ToString('o')+' '+$Text; $lines.Add($line); Write-Host $line }
function Need([bool]$Ok,[string]$Reason) { if (!$Ok) { throw $Reason } }
function Save([string]$Path,[string]$Text) {
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $Path) | Out-Null
    [IO.File]::WriteAllText($Path,($Text -replace "`r`n","`n"),$utf8)
}
function Native([string]$Exe,[string[]]$Arguments) {
    $saved=$ErrorActionPreference; $ErrorActionPreference='Continue'
    try { $raw=& $Exe @Arguments 2>&1; $code=$LASTEXITCODE } finally { $ErrorActionPreference=$saved }
    $text=($raw | ForEach-Object { $_.ToString() }) -join "`n"
    Need ($code -eq 0) "$Exe exit=$code $($Arguments -join ' '): $text"
    return $text.Trim()
}
function Safe-Child([string]$Root,[string]$Relative) {
    Need (![IO.Path]::IsPathRooted($Relative) -and $Relative -notmatch '(^|[/\\])\.\.([/\\]|$)|[:\r\n]') 'Unsafe checksum path'
    $base=[IO.Path]::GetFullPath($Root).TrimEnd('\','/')+[IO.Path]::DirectorySeparatorChar
    $path=[IO.Path]::GetFullPath((Join-Path $base $Relative))
    Need ($path.StartsWith($base,[StringComparison]::OrdinalIgnoreCase)) 'Path escapes checksum root'
    $cursor=Get-Item -LiteralPath $path -Force
    while ($cursor -and $cursor.FullName.Length -ge $base.Length) {
        Need (($cursor.Attributes -band [IO.FileAttributes]::ReparsePoint) -eq 0) 'Symlink/reparse points are not packaged'
        $cursor=if ($cursor.PSIsContainer) {$cursor.Parent} else {$cursor.Directory}
    }
    return [IO.Path]::GetFullPath((Join-Path $base $Relative))
}
function Write-Sums([string]$Root,[string]$Destination) {
    $base=(Resolve-Path -LiteralPath $Root).Path.TrimEnd('\','/')
    $dest=[IO.Path]::GetFullPath($Destination)
    $records=[Collections.Generic.List[string]]::new()
    foreach ($file in @(Get-ChildItem -LiteralPath $base -Recurse -File -Force | Sort-Object FullName)) {
        if ($file.FullName -eq $dest) { continue }
        $relative=$file.FullName.Substring($base.Length+1).Replace('\','/')
        $null=Safe-Child $base $relative
        $records.Add((Get-FileHash -LiteralPath $file.FullName -Algorithm SHA256).Hash.ToLowerInvariant()+'  '+$relative)
    }
    Need ($records.Count -gt 0) 'Refusing empty checksum manifest'
    Save $dest (($records -join "`n")+"`n")
    Log "CHECKSUMS_GENERATED count=$($records.Count) root=$base"
}
function Verify-Sums([string]$Root,[string]$Manifest) {
    $seen=[Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
    foreach ($line in Get-Content -LiteralPath $Manifest -Encoding UTF8) {
        if (!$line.Trim() -or $line.StartsWith('#')) { continue }
        Need ($line -cmatch '^([a-f0-9]{64})  (.+)$') 'Malformed SHA256 manifest line'
        $expected=$Matches[1]; $name=$Matches[2]
        Need ($seen.Add($name)) 'Duplicate checksum entry'
        $path=Safe-Child $Root $name
        Need ((Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash -ieq $expected) "Checksum mismatch: $name"
    }
    Need ($seen.Count -gt 0) 'Empty checksum manifest'
    Log "CHECKSUM_VERIFY PASS count=$($seen.Count) (integrity only; not release approval)"
}
function Project-Check([string]$Name) { Need ($Name -cmatch '^railway-demo-[a-z0-9][a-z0-9-]{0,35}$') 'Only isolated railway-demo-* projects are allowed' }
function Lifecycle-Plan([string]$Operation,[string]$Current,[string]$Next,[string]$Compose) {
    Project-Check $Current
    $base=@('compose','-p',$Current,'-f',$Compose)
    $commands=[Collections.Generic.List[object]]::new()
    if ($Operation -eq 'Start') { $commands.Add(($base+@('up','-d','--no-build','--pull','never'))) }
    elseif ($Operation -eq 'Stop') { $commands.Add(($base+@('stop','--timeout','20'))) }
    elseif ($Operation -eq 'Reset') {
        Project-Check $Next; Need ($Next -cne $Current) 'Reset requires a different fresh NextProject'
        $commands.Add(($base+@('stop','--timeout','20')))
        $commands.Add(@('compose','-p',$Next,'-f',$Compose,'up','-d','--no-build','--pull','never'))
    } else { throw 'Unknown lifecycle operation' }
    return ,$commands
}
function Run-Plan($Commands,[scriptblock]$Invoker) {
    foreach ($command in $Commands) {
        Log ('DOCKER '+($command -join ' '))
        $null=& $Invoker $command
    }
}
function Bundle-Metadata {
    Need (![string]::IsNullOrWhiteSpace($BundlePath)) 'Pass BundlePath'
    Verify-Sums $BundlePath (Join-Path $BundlePath 'checksums.sha256')
    $meta=Get-Content -LiteralPath (Join-Path $BundlePath 'bundle.json') -Raw -Encoding UTF8 | ConvertFrom-Json
    Need ($meta.format -eq 'TV6-D29-v1' -and $meta.candidate -cmatch '^[a-f0-9]{40}$') 'Unsupported bundle metadata'
    return $meta
}
function Make-Package {
    Need ($CandidateRevision -cmatch '^[a-f0-9]{40}$') 'Package requires explicit CandidateRevision (D28 RC; not a release tag)'
    $resolved=Native git @('-C',$repo,'rev-parse',"$CandidateRevision^{commit}")
    Need ($resolved -ceq $CandidateRevision) 'Candidate is not the requested full commit SHA'
    Need (!(Test-Path -LiteralPath $BundlePath) -and !(Test-Path -LiteralPath ($BundlePath+'.zip'))) 'Bundle destination already exists; use a new directory'
    New-Item -ItemType Directory -Path $BundlePath | Out-Null
    $source=Join-Path $BundlePath 'source'
    New-Item -ItemType Directory -Path $source | Out-Null
    $archive=Join-Path $BundlePath 'source-candidate.zip'
    $null=Native git @('-C',$repo,'archive','--format=zip',"--output=$archive",$CandidateRevision,'pom.xml','AGENTS.md','shared','backend-node','desktop-client','desktop-monitor','integration-tests','docker','database','configs','scripts','docs/specs')
    [IO.Compression.ZipFile]::ExtractToDirectory($archive,$source)
    Copy-Item -LiteralPath $PSCommandPath -Destination (Join-Path $BundlePath 'demo-reset-all.ps1')
    Copy-Item -LiteralPath (Join-Path $repo 'docs/implementation/demo-runbook.md') -Destination (Join-Path $BundlePath 'demo-runbook.md')
    $missing=[Collections.Generic.List[string]]::new()
    $images=[Collections.Generic.List[object]]::new()
    foreach ($kind in @('backend','postgres')) {
        $tag=if ($kind -eq 'backend') {$BackendImage} else {$PostgresImage}
        try {
            Need (![string]::IsNullOrWhiteSpace($tag)) "Missing $kind image reference"
            $image=@((Native docker @('image','inspect',$tag) | ConvertFrom-Json))[0]
            if ($kind -eq 'backend') {
                Need ($image.Config.Labels.'org.opencontainers.image.revision' -ceq $CandidateRevision) 'Backend image revision label does not match D28 candidate'
            }
            $name="$kind-image.tar"
            $null=Native docker @('image','save','--output',(Join-Path $BundlePath $name),$tag)
            $images.Add([PSCustomObject]@{ kind=$kind; reference=$tag; id=$image.Id; archive=$name })
            Log "IMAGE_EXPORTED kind=$kind id=$($image.Id) candidate=$CandidateRevision"
        } catch { $missing.Add("${kind}: $($_.Exception.Message)"); Log "KHONG_DAT image $kind : $($_.Exception.Message)" }
    }
    # Normalize the frozen DEV Compose; avoid its fixed global names and host DB ports.
    # Output is generated inside dist, never overwrite the reviewed source manifest.
    $config=Native docker @('compose','--profile','all','-f',(Join-Path $source 'docker/compose.dev.yml'),'config','--format','json') | ConvertFrom-Json
    $config.PSObject.Properties.Remove('name')
    foreach ($network in $config.networks.PSObject.Properties) { $network.Value.PSObject.Properties.Remove('name') }
    foreach ($volume in $config.volumes.PSObject.Properties) { $volume.Value.PSObject.Properties.Remove('name') }
    foreach ($property in $config.services.PSObject.Properties) {
        $service=$property.Value
        foreach ($key in @('container_name','profiles','build')) { $service.PSObject.Properties.Remove($key) }
        $service | Add-Member -Force NoteProperty pull_policy 'never'
        # Public demo credentials only: never package a caller's local PG password.
        if ($property.Name -match '(\d+)$') { $nodeNumber=$Matches[1] } else { throw 'Unexpected service name' }
        if ($property.Name -like 'backend-node-*') {
            $service.image=if ($BackendImage) {$BackendImage} else {'railway-backend-node:NOT_AVAILABLE'}
            $service.environment.DB_PASSWORD='railway_demo_offline_only'
            $service.environment.DB_USER='railway'
            $service.environment.DB_NAME="railway_node$nodeNumber"
            $service | Add-Member -Force NoteProperty entrypoint @('java','-cp','/app/backend-node.jar:/app/lib/*','vn.nhom6.railway.node.NodeMain')
        } else {
            $service.image=$PostgresImage; $service.PSObject.Properties.Remove('ports')
            $service.environment.POSTGRES_PASSWORD='railway_demo_offline_only'
            $service.environment.POSTGRES_USER='railway'
            $service.environment.POSTGRES_DB="railway_node$nodeNumber"
            $service.healthcheck.test=@('CMD-SHELL','pg_isready -U railway -d railway_node'+$nodeNumber)
        }
        foreach ($mount in @($service.volumes)) {
            if ($mount.type -eq 'bind') { Need ($mount.target -eq '/docker-entrypoint-initdb.d') 'Unexpected bind mount'; $mount.source='./source/database/migration' }
        }
    }
    Save (Join-Path $BundlePath 'compose.json') (ConvertTo-Json $config -Depth 40)
    if ($ClientZip) {
        Need ($ClientSha256 -cmatch '^[a-fA-F0-9]{64}$' -and $ClientRevision -cmatch '^[a-f0-9]{40}$') 'Client handoff needs expected SHA256 and reviewed source revision'
        Need ((Get-FileHash -LiteralPath $ClientZip -Algorithm SHA256).Hash -ieq $ClientSha256) 'Client handoff checksum mismatch'
        Copy-Item -LiteralPath $ClientZip -Destination (Join-Path $BundlePath 'client-d29.zip')
    } else { $missing.Add('Client D29 jpackage ZIP has not been received; log from another machine is not a local artifact') }
    if ($MonitorDirectory) {
        foreach ($file in @('monitor.cmd','runtime/bin/java.exe','lib')) { Need (Test-Path -LiteralPath (Join-Path $MonitorDirectory $file)) "Incomplete offline monitor handoff: $file" }
        Need (@(Get-ChildItem -LiteralPath $MonitorDirectory -Recurse -Force | Where-Object { $_.Attributes -band [IO.FileAttributes]::ReparsePoint }).Count -eq 0) 'Monitor handoff contains reparse points'
        Copy-Item -LiteralPath $MonitorDirectory -Destination (Join-Path $BundlePath 'monitor') -Recurse
    } else { $missing.Add('Monitor runtime/lib offline handoff not supplied; source alone cannot launch JavaFX offline') }
    $meta=[ordered]@{ format='TV6-D29-v1'; candidate=$CandidateRevision; toolingSha256=(Get-FileHash $PSCommandPath -Algorithm SHA256).Hash.ToLowerInvariant();
        createdAtUtc=[DateTime]::UtcNow.ToString('o'); images=@($images); clientRevision=$ClientRevision;
        backendReady=($images.Count -eq 2); offlineComplete=($missing.Count -eq 0); blockers=@($missing);
        release='NOT_APPROVED_G7'; acceptance='NOT_RUN_D29_NOT_PHYSICAL_LAN' }
    Save (Join-Path $BundlePath 'bundle.json') (ConvertTo-Json $meta -Depth 12)
    Write-Sums $BundlePath (Join-Path $BundlePath 'checksums.sha256')
    Verify-Sums $BundlePath (Join-Path $BundlePath 'checksums.sha256')
    [IO.Compression.ZipFile]::CreateFromDirectory($BundlePath,($BundlePath+'.zip'),[IO.Compression.CompressionLevel]::Optimal,$false)
    Log "PACKAGE_ARCHIVE=$BundlePath.zip SHA256=$((Get-FileHash -LiteralPath ($BundlePath+'.zip') -Algorithm SHA256).Hash.ToLowerInvariant())"
    foreach ($reason in $missing) { Log "KHONG_DAT final offline package: $reason" }
    if ($missing.Count) { $script:exitCode=2 } else { Log 'PACKAGE_COMPONENTS_PRESENT; still requires offline launch/real acceptance, not G7 PASS' }
}
function Self-Tests {
    $temp=Join-Path ([IO.Path]::GetTempPath()) ('railway-d29-selftest-'+[Guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Path $temp | Out-Null
    $testCount=0
    function Reject([scriptblock]$Body) { $rejected=$false; try { & $Body | Out-Null } catch { $rejected=$true }; Need $rejected 'Invalid input incorrectly accepted' }
    Project-Check 'railway-demo-test'; $testCount++; Log 'SELFTEST PASS isolated project'
    Reject { Project-Check 'docker' }; $testCount++; Log 'SELFTEST PASS refuses shared project'
    $start=Lifecycle-Plan Start 'railway-demo-old' '' 'compose.json'
    Need (($start[0] -join ' ') -match '--no-build --pull never') 'Offline start flags missing'; $testCount++
    $stop=Lifecycle-Plan Stop 'railway-demo-old' '' 'compose.json'
    Need (($stop[0] -join ' ') -match 'stop --timeout 20$') 'Stop must preserve storage'; $testCount++
    $reset=Lifecycle-Plan Reset 'railway-demo-old' 'railway-demo-new' 'compose.json'
    Need ($reset.Count -eq 2 -and ($reset[0] -join ' ') -match 'stop' -and ($reset[1] -join ' ') -match 'railway-demo-new') 'Reset barrier missing'; $testCount++
    Reject { Lifecycle-Plan Reset 'railway-demo-old' 'railway-demo-old' 'compose.json' }; $testCount++
    $script:fakeCalls=0
    Reject { Run-Plan $reset { param($a) $script:fakeCalls++; throw 'FAKE_STOP_FAILURE' } }
    Need ($script:fakeCalls -eq 1) 'Started new cluster after stop failure'; $testCount++
    $script:fakeCalls=0; Run-Plan $reset { param($a) $script:fakeCalls++ }
    Need ($script:fakeCalls -eq 2) 'Fake lifecycle command missing'; $testCount++
    Need ((($reset | ForEach-Object { $_ -join ' ' }) -join ';') -notmatch 'down|volume rm|prune') 'Destructive command in reset'; $testCount++
    Save (Join-Path $temp 'file with space.txt') "fixture`n"
    $manifest=Join-Path $temp 'checksums.sha256'; Write-Sums $temp $manifest; Verify-Sums $temp $manifest; $testCount++
    Save (Join-Path $temp 'file with space.txt') 'tampered'; Reject { Verify-Sums $temp $manifest }; $testCount++
    Reject { Safe-Child $temp '../outside' }; $testCount++
    Save $manifest ''; Reject { Verify-Sums $temp $manifest }; $testCount++
    Log "SELFTEST PASS count=$testCount; synthetic files/fake Docker only; real lifecycle/GUI/G7 NOT_RUN"
}
try {
    Log "TV6-D29 action=$Action checkerSHA256=$((Get-FileHash $PSCommandPath -Algorithm SHA256).Hash)"
    if (!$BundlePath) { $BundlePath=Join-Path $repo ('dist/railway-offline-'+$(if ($CandidateRevision) {$CandidateRevision.Substring(0,12)} else {'candidate'})) }
    $BundlePath=[IO.Path]::GetFullPath($BundlePath)
    switch ($Action) {
        SelfTest { Self-Tests }
        Checksums {
            Need (![string]::IsNullOrWhiteSpace($ChecksumRoot)) 'Pass ChecksumRoot (only package files; do not hash the whole repository)'
            if (!$ManifestPath) { $ManifestPath=Join-Path $ChecksumRoot 'checksums.sha256' }
            Write-Sums $ChecksumRoot $ManifestPath
        }
        Verify {
            if ($ChecksumRoot) { if (!$ManifestPath) {$ManifestPath=Join-Path $ChecksumRoot 'checksums.sha256'}; Verify-Sums $ChecksumRoot $ManifestPath }
            else { $meta=Bundle-Metadata; if (!$meta.offlineComplete) { Log ('KHONG_DAT INCOMPLETE: '+($meta.blockers -join '; ')); $exitCode=2 } }
        }
        Package { Make-Package }
        default {
            $operation=if ($Action -eq 'Plan') {'Reset'} else {$Action}
            if ($Action -eq 'Plan' -and !$NextProject) { $NextProject='railway-demo-next' }
            $plan=Lifecycle-Plan $operation $Project $NextProject (Join-Path $BundlePath 'compose.json')
            if (!$Execute -or $Action -eq 'Plan') {
                foreach ($command in $plan) { Log ('DRY_RUN docker '+($command -join ' ')) }
                Log 'REAL_LIFECYCLE NOT_RUN; no containers, volumes or client journals changed'
            } else {
                $meta=Bundle-Metadata
                if ($operation -ne 'Stop') { Need ($meta.backendReady -eq $true) 'Backend/Postgres image archives missing; package incomplete' }
                if ($operation -eq 'Reset') {
                    $containers=Native docker @('ps','-aq','--filter',"label=com.docker.compose.project=$NextProject")
                    # Include unlabeled volumes with the future project name too:
                    # Compose can otherwise adopt manually created storage.
                    $volumes=Native docker @('volume','ls','-q','--filter',"name=$NextProject")
                    Need (!$containers -and !$volumes) 'NextProject already has containers/volumes; choose a fresh project'
                }
                if ($operation -ne 'Stop') {
                    foreach ($image in $meta.images) {
                        $id=Native docker @('image','inspect','--format','{{.Id}}',$image.reference)
                        Need ($id -ceq $image.id) "Load matching bundled image first: $($image.archive)"
                    }
                }
                Run-Plan $plan { param($a) Native docker $a }
                Log 'LIFECYCLE_COMMANDS PASS; check real NODE_STATUS/SQL before acceptance; not a Leader/quorum PASS'
            }
        }
    }
} catch { $exitCode=1; Log "KHONG_DAT ERROR: $($_.Exception.Message)" }
finally {
    Log "FINAL exit=$exitCode; NO_TAG_CREATION; no volume deletion or journal cleanup"
    Save ([IO.Path]::GetFullPath($ResultLog)) (($lines -join "`n")+"`n")
    Write-Host "Evidence=$ResultLog"
}
exit $exitCode
