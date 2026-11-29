# ==============================================================================
# RAILWAY DISTRIBUTED SYSTEM - NHOM 6
# SCRIPT DONG GOI VA KIEM CHUNG DESKTOP CLIENT (TASK TV1-D29)
# Owner: TV1 (Khoa - Desktop Client JavaFX)
# ==============================================================================
# Chuc nang:
#   - Build : Bien dich release, copy dependencies, jpackage app-image, tao zip & SHA256
#   - Verify: Kiem tra su ton tai, SHA256, runtime nhung kem, va ve sinh goi (0 Mock/Fake/log)
# ==============================================================================

[CmdletBinding()]
param(
    [ValidateSet("Build", "Verify")]
    [string]$Action = "Build",

    [ValidateSet("dev", "lan")]
    [string]$Profile = "dev",

    [switch]$SkipTests
)

$ErrorActionPreference = "Stop"

$SCRIPT_DIR = Split-Path -Parent $MyInvocation.MyCommand.Definition
$ROOT_DIR = (Resolve-Path "$SCRIPT_DIR\..").Path
$DIST_DIR = "$ROOT_DIR\dist"
$APP_IMAGE_DIR = "$DIST_DIR\railway-client"
$ZIP_FILE = "$DIST_DIR\railway-client-1.0.0-rc1-win64.zip"
$SHA_FILE = "$DIST_DIR\SHA256SUMS-client.txt"
$JPACKAGE_INPUT = "$ROOT_DIR\desktop-client\target\jpackage-input"

function Write-Info([string]$msg) {
    Write-Host "[INFO] $msg" -ForegroundColor Cyan
}

function Write-Success([string]$msg) {
    Write-Host "[PASS] $msg" -ForegroundColor Green
}

function Write-Warn([string]$msg) {
    Write-Host "[WARN] $msg" -ForegroundColor Yellow
}

function Write-Err([string]$msg) {
    Write-Host "[ERROR] $msg" -ForegroundColor Red
}

# ==============================================================================
# ACTION: BUILD
# ==============================================================================
if ($Action -eq "Build") {
    Write-Info "Bat dau qua trinh dong goi Desktop Client (TV1-D29)..."

    # 1. Kiem tra toolchain
    Write-Info "Kiem tra jpackage va cong cu..."
    $jpackageCmd = Get-Command jpackage -ErrorAction SilentlyContinue
    if (-not $jpackageCmd) {
        Write-Err "Khong tim thay jpackage tren PATH. Yeu cau JDK 21+ co san jpackage!"
        exit 1
    }
    Write-Info "Tim thay jpackage: $($jpackageCmd.Source)"

    # 2. Don dep va tao thu muc dist
    if (Test-Path $DIST_DIR) {
        Write-Info "Don dep thu muc dist cu..."
        Remove-Item -Recurse -Force $DIST_DIR
    }
    New-Item -ItemType Directory -Path $DIST_DIR -Force | Out-Null

    # 3. Chay Maven build release
    Write-Info "Bien dich va dong goi Maven release..."
    Set-Location $ROOT_DIR
    $mvnArgs = @("-B", "-ntp", "-pl", "desktop-client", "-am", "clean", "package", "-Prelease", "-Dmaven.compiler.release=21")
    if ($SkipTests) {
        $mvnArgs += "-DskipTests"
    }
    Write-Info "Chay lenh: mvn $($mvnArgs -join ' ')"
    & mvn $mvnArgs
    if ($LASTEXITCODE -ne 0) {
        Write-Err "Maven build that bai voi exit code $LASTEXITCODE!"
        exit $LASTEXITCODE
    }

    # 4. Chuan bi thu muc dau vao cho jpackage
    Write-Info "Chuan bi jpackage input directory tai $JPACKAGE_INPUT..."
    if (Test-Path $JPACKAGE_INPUT) {
        Remove-Item -Recurse -Force $JPACKAGE_INPUT
    }
    New-Item -ItemType Directory -Path $JPACKAGE_INPUT -Force | Out-Null

    $mainJar = "$ROOT_DIR\desktop-client\target\desktop-client-1.0.0-SNAPSHOT.jar"
    if (-not (Test-Path $mainJar)) {
        Write-Err "Khong tim thay main JAR: $mainJar"
        exit 1
    }
    Copy-Item $mainJar -Destination $JPACKAGE_INPUT

    $libDir = "$ROOT_DIR\desktop-client\target\lib"
    if (Test-Path $libDir) {
        Copy-Item "$libDir\*.jar" -Destination $JPACKAGE_INPUT
    }

    # 5. Chay jpackage de tao app-image
    Write-Info "Chay jpackage tao app-image tai $APP_IMAGE_DIR..."
    $jpackageArgs = @(
        "--type", "app-image",
        "--name", "railway-client",
        "--input", $JPACKAGE_INPUT,
        "--main-jar", "desktop-client-1.0.0-SNAPSHOT.jar",
        "--main-class", "vn.nhom6.railway.client.MainLauncher",
        "--dest", $DIST_DIR,
        "--app-version", "1.0.0",
        "--vendor", "Nhom 6",
        "--description", "He thong ban ve tau cao toc SE-001 - Desktop Client",
        "--java-options", "-Drelease.mode=true",
        "--java-options", "-Dclient.mode=socket"
    )

    & jpackage $jpackageArgs
    if ($LASTEXITCODE -ne 0) {
        Write-Err "jpackage tao app-image that bai voi exit code $LASTEXITCODE!"
        exit $LASTEXITCODE
    }

    # 6. Sao chep file cau hinh mau ra ngoai goi cai dat (ben canh ung dung)
    Write-Info "Sao chep cau hinh ngoai vao $APP_IMAGE_DIR\config..."
    $configDir = "$APP_IMAGE_DIR\config"
    New-Item -ItemType Directory -Path $configDir -Force | Out-Null

    $devExample = "$ROOT_DIR\desktop-client\src\main\resources\config\client.properties"
    $lanExample = "$ROOT_DIR\desktop-client\src\main\resources\config\client-lan.properties"
    Copy-Item $devExample -Destination "$configDir\client.properties.example"
    Copy-Item $lanExample -Destination "$configDir\client-lan.properties.example"

    # Tao file client.properties mac dinh cho dev profile de san sang chay thu
    Copy-Item $devExample -Destination "$configDir\client.properties"

    # Tao file README huong dan nhanh trong goi
    $readmeContent = @"
================================================================================
HE THONG BAN VE TAU CAO TOC SE-001 - DESKTOP CLIENT (NHOM 6)
BAN DONG GOI RELEASE CANDIDATE (TV1-D29)
================================================================================

1. YEU CAU HE THONG:
   - He dieu hanh: Windows 10/11 64-bit.
   - KHONG can cai dat san Java/JDK vi ung dung da duoc nhung kem runtime Java 21 LTS
     chuyen biet trong thu muc 'runtime'.

2. CACH CHAY:
   - Chay truc tiep bang cach nhap dup vao 'railway-client.exe'
     hoac chay tu PowerShell / CMD:
       .\railway-client.exe

3. CAU HINH ENDPOINT CUM (NGOAI GOI CAI DAT):
   - Mac dinh ung dung nap file cau hinh tai: config\client.properties
   - Khi ket noi vao mang LAN gom 5 laptop voter (TV6-D24 / TV3-D08):
       1) Sao chep file 'config\client-lan.properties.example' thanh 'config\client.properties'.
       2) Cap nhat dia chi IP thuc te cua 5 laptop voter.
       3) Khoi dong lai ung dung.
   - Hoac chi dinh file cau hinh bat ky bang tham so:
       .\railway-client.exe -Dclient.config=C:\path\to\my-config.properties

4. DU LIEU NGUOI DUNG & QUYEN RIENG TU:
   - Thuc muc journal duoc luu tai: %LOCALAPPDATA%\railway-client\journal\
   - Sau buoi demo, co the xoa sach lich su request bang cach xoa thu muc tren.

Lien he ho tro: TV1 (Khoa - Desktop Client)
================================================================================
"@
    Set-Content -Path "$APP_IMAGE_DIR\README.txt" -Value $readmeContent -Encoding UTF8

    # 7. Dong goi file zip
    Write-Info "Nen thu muc app-image thanh file zip: $ZIP_FILE..."
    Compress-Archive -Path "$APP_IMAGE_DIR" -DestinationPath $ZIP_FILE -Force

    # 8. Tinh toan SHA256
    Write-Info "Tinh toan checksum SHA256 cho goi phat hanh..."
    $zipHash = (Get-FileHash -Path $ZIP_FILE -Algorithm SHA256).Hash.ToLower()
    $exePath = "$APP_IMAGE_DIR\railway-client.exe"
    $exeHash = (Get-FileHash -Path $exePath -Algorithm SHA256).Hash.ToLower()

    $shaLines = @(
        "$zipHash  railway-client-1.0.0-rc1-win64.zip",
        "$exeHash  railway-client/railway-client.exe"
    )
    Set-Content -Path $SHA_FILE -Value $shaLines -Encoding UTF8

    Write-Success "Dong goi hoan tat thanh cong!"
    Write-Host "--------------------------------------------------" -ForegroundColor Yellow
    Write-Host "File ZIP : $ZIP_FILE"
    Write-Host "SHA256   : $zipHash"
    Write-Host "EXE      : $exePath"
    Write-Host "SHA256   : $exeHash"
    Write-Host "Checksums: $SHA_FILE"
    Write-Host "--------------------------------------------------" -ForegroundColor Yellow
    exit 0
}

# ==============================================================================
# ACTION: VERIFY
# ==============================================================================
if ($Action -eq "Verify") {
    Write-Info "Bat dau kiem tra (Verify) goi phat hanh TV1-D29..."

    $allPassed = $true

    # 1. Kiem tra su ton tai cua thu muc app-image va file exe
    $exePath = "$APP_IMAGE_DIR\railway-client.exe"
    if (Test-Path $exePath) {
        Write-Success "Tim thay file thuc thi launcher: $exePath"
    } else {
        Write-Err "Khong tim thay launcher: $exePath"
        $allPassed = $false
    }

    # 2. Kiem tra runtime nhung kem (runtime\bin\server\jvm.dll hoac runtime\bin\java.exe)
    $embeddedJvm = "$APP_IMAGE_DIR\runtime\bin\server\jvm.dll"
    $embeddedJava = "$APP_IMAGE_DIR\runtime\bin\java.exe"
    $releaseFile = "$APP_IMAGE_DIR\runtime\release"

    if ((Test-Path $embeddedJvm) -or (Test-Path $embeddedJava)) {
        Write-Success "Tim thay HotSpot JVM runtime nhung kem tai runtime/bin!"
        if (Test-Path $releaseFile) {
            $javaVerLine = Get-Content $releaseFile | Where-Object { $_ -match "^JAVA_VERSION=" }
            Write-Info "Phien ban runtime nhung: $javaVerLine"
        }
    } else {
        Write-Err "Khong tim thay runtime nhung (khong tim thay jvm.dll hoac java.exe tai $APP_IMAGE_DIR\runtime\bin)!"
        $allPassed = $false
    }

    # 3. Kiem tra file ZIP va file SHA256
    if (Test-Path $ZIP_FILE) {
        Write-Success "Tim thay file phat hanh ZIP: $ZIP_FILE"
    } else {
        Write-Err "Khong tim thay file ZIP: $ZIP_FILE"
        $allPassed = $false
    }

    if (Test-Path $SHA_FILE) {
        Write-Success "Tim thay file checksums SHA256: $SHA_FILE"
        $recordedLines = Get-Content $SHA_FILE
        $currentZipHash = (Get-FileHash -Path $ZIP_FILE -Algorithm SHA256).Hash.ToLower()
        if ($recordedLines[0] -match "^$currentZipHash\s+") {
            Write-Success "Checksum SHA256 cua file ZIP khop chinh xac tuyet doi!"
        } else {
            Write-Err "Checksum SHA256 cua file ZIP KHONG KHOP! Ghi nhan: $($recordedLines[0]), Tinh duoc: $currentZipHash"
            $allPassed = $false
        }
    } else {
        Write-Err "Khong tim thay file checksum: $SHA_FILE"
        $allPassed = $false
    }

    # 4. Kiem tra cau hinh mau ngoai goi
    $configDir = "$APP_IMAGE_DIR\config"
    if ((Test-Path "$configDir\client.properties.example") -and (Test-Path "$configDir\client-lan.properties.example")) {
        Write-Success "Tim thay cac file cau hinh mau trong config/: client.properties.example, client-lan.properties.example"
    } else {
        Write-Err "Thieu file cau hinh mau ngoai goi trong $configDir"
        $allPassed = $false
    }

    # 5. Kiem tra ve sinh goi (Goi khong chua Mock, Fake, test resources, logs)
    Write-Info "Kiem tra ve sinh goi (Hygiene check)..."
    $appJarDir = "$APP_IMAGE_DIR\app"
    if (Test-Path $appJarDir) {
        $jars = Get-ChildItem -Path $appJarDir -Filter "*.jar"
        $hasMockOrFake = $false
        foreach ($jar in $jars) {
            $jarEntries = & jar tf $jar.FullName
            $badEntries = $jarEntries | Where-Object { $_ -match "vn/nhom6/railway/.*(Mock|Fake|dev/).*\.class" }
            if ($badEntries) {
                Write-Err "Phat hien class Mock/Fake trong $($jar.Name):"
                $badEntries | ForEach-Object { Write-Host "  $_" -ForegroundColor Red }
                $hasMockOrFake = $true
            }
        }
        if (-not $hasMockOrFake) {
            Write-Success "Kiem tra JAR: 0 Mock, 0 Fake, 0 dev classes trong toan bo goi release!"
        } else {
            $allPassed = $false
        }
    }

    # Kiem tra khong chua file log, journal cu hay credentials
    $leakFiles = Get-ChildItem -Path $APP_IMAGE_DIR -Recurse -Include "*.log", "journal.jsonl", "journal.lock", "*.key", "*.pem"
    if ($leakFiles.Count -eq 0) {
        Write-Success "Kiem tra file nhay cam: 0 log, 0 journal cu, 0 key/pem trong goi!"
    } else {
        Write-Err "Phat hien file nhay cam trong goi cai dat:"
        $leakFiles | ForEach-Object { Write-Host "  $($_.FullName)" -ForegroundColor Red }
        $allPassed = $false
    }

    if ($allPassed) {
        Write-Success "TAT CA CAC KIEM TRA (VERIFY) DAT CHUAN 100%! GOI RELEASE SAN SANG BAN GIAO CHO TV6."
        exit 0
    } else {
        Write-Err "Co loi trong qua trinh Verify goi release!"
        exit 1
    }
}
