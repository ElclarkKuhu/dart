[CmdletBinding()]
param(
    [string]$Version = "",
    [string]$OutputBaseFilename = "",
    [switch]$SkipBuild
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Push-Location $repoRoot
try {
    if ([string]::IsNullOrWhiteSpace($Version)) {
        $cargoToml = Get-Content (Join-Path $repoRoot "Cargo.toml") -Raw
        if ($cargoToml -match '(?m)^version\s*=\s*"([^"]+)"') {
            $Version = $Matches[1]
        } else {
            $Version = "0.1.0"
        }
    }

    if (-not $SkipBuild) {
        Write-Host "[Dart] Building release binaries..."
        cargo build --workspace --release
        if ($LASTEXITCODE -ne 0) { throw "cargo build failed" }
    }

    $stageDir = Join-Path $repoRoot "dist\dart"
    if (Test-Path $stageDir) { Remove-Item $stageDir -Recurse -Force }
    New-Item -ItemType Directory -Path $stageDir -Force | Out-Null

    Copy-Item "target\release\dart.exe" $stageDir
    Copy-Item "target\release\dart-cli.exe" $stageDir
    Copy-Item "target\release\dart-native-host.exe" $stageDir
    Copy-Item "LICENSE" $stageDir
    Copy-Item "README.md" $stageDir
    Copy-Item "extension" (Join-Path $stageDir "extension") -Recurse

    $iscc = $null
    $isccCmd = Get-Command iscc -ErrorAction SilentlyContinue
    if ($null -ne $isccCmd) {
        $iscc = $isccCmd.Source
    } else {
        $candidates = @(
            "${env:ProgramFiles(x86)}\Inno Setup 6\ISCC.exe",
            "${env:ProgramFiles}\Inno Setup 6\ISCC.exe",
            "$env:LOCALAPPDATA\Programs\Inno Setup 6\ISCC.exe"
        )
        foreach ($c in $candidates) {
            if (Test-Path $c) {
                $iscc = $c
                break
            }
        }
    }

    if ([string]::IsNullOrWhiteSpace($iscc)) {
        throw "Inno Setup 6 (ISCC.exe) not found. Install it via: winget install JRSoftware.InnoSetup"
    }

    $cleanVer = $Version.TrimStart('v', 'V')
    if ([string]::IsNullOrWhiteSpace($OutputBaseFilename)) {
        $OutputBaseFilename = "dart-setup-v$cleanVer-win64"
    }

    $issPath = Join-Path $repoRoot "installer\dart.iss"
    $distDir = Join-Path $repoRoot "dist"
    Write-Host "[Dart] Compiling Inno Setup installer ($OutputBaseFilename.exe)..."
    & $iscc `
        "/DMyAppVersion=$cleanVer" `
        "/DMySourceDir=$stageDir" `
        "/DMyOutputDir=$distDir" `
        "/DMyOutputBaseFilename=$OutputBaseFilename" `
        $issPath

    if ($LASTEXITCODE -ne 0) { throw "ISCC.exe failed with exit code $LASTEXITCODE" }

    $exePath = Join-Path $distDir "$OutputBaseFilename.exe"
    $hash = (Get-FileHash $exePath -Algorithm SHA256).Hash.ToLowerInvariant()
    Write-Host "[Dart] Installer built: $exePath"
    Write-Host "[Dart] SHA-256: $hash"
} finally {
    Pop-Location
}
