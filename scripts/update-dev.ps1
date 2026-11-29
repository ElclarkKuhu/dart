[CmdletBinding()]
param(
    [string]$Repo = "",
    [string]$InstallDir = (Join-Path $env:LOCALAPPDATA "Dart\dev-bin"),
    [string]$Tag = "dev-latest",
    [switch]$Watch,
    [int]$IntervalSeconds = 60,
    [switch]$NoLaunch,
    [switch]$Force,
    [string]$Token = $env:GITHUB_TOKEN
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$DefaultRepo = "ElclarkKuhu/dart"

function Resolve-GitHubRepo {
    param([string]$ExplicitRepo)
    if (-not [string]::IsNullOrWhiteSpace($ExplicitRepo)) {
        return $ExplicitRepo.Trim().Trim('/')
    }

    $gitCmd = Get-Command git -ErrorAction SilentlyContinue
    if ($null -ne $gitCmd) {
        $prevErr = $ErrorActionPreference
        $ErrorActionPreference = "Continue"
        $remoteUrl = (& git remote get-url origin 2>$null)
        $exitCode = $LASTEXITCODE
        $ErrorActionPreference = $prevErr
        if ($exitCode -eq 0 -and -not [string]::IsNullOrWhiteSpace($remoteUrl)) {
            $remoteUrl = $remoteUrl.Trim()
            if ($remoteUrl -match 'github\.com[:/](?<owner>[^/]+)/(?<name>[^/.]+?)(?:\.git)?$') {
                return "$($Matches['owner'])/$($Matches['name'])"
            }
        }
    }

    return $DefaultRepo
}

function Get-RequestHeaders {
    param([string]$AuthToken, [switch]$JsonApi)
    $headers = @{
        "User-Agent"    = "Dart-Dev-Updater"
        "Cache-Control" = "no-cache"
    }
    if ($JsonApi) {
        $headers["Accept"] = "application/vnd.github+json"
    }
    if (-not [string]::IsNullOrWhiteSpace($AuthToken)) {
        $headers["Authorization"] = "Bearer $AuthToken"
    }
    return $headers
}

function Get-DevManifest {
    param(
        [string]$RepoSlug,
        [string]$ReleaseTag,
        [string]$AuthToken
    )

    $cacheBust = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    if ([string]::IsNullOrWhiteSpace($AuthToken)) {
        $directUrl = "https://github.com/$RepoSlug/releases/download/$ReleaseTag/manifest.json?t=$cacheBust"
        try {
            return Invoke-RestMethod -Uri $directUrl -Headers (Get-RequestHeaders) -TimeoutSec 20
        } catch {
            # Fall back to GitHub API below
        }
    }

    $apiUrl = "https://api.github.com/repos/$RepoSlug/releases/tags/$ReleaseTag"
    $release = Invoke-RestMethod -Uri $apiUrl -Headers (Get-RequestHeaders -AuthToken $AuthToken -JsonApi) -TimeoutSec 20
    $manifestAsset = $release.assets | Where-Object { $_.name -eq "manifest.json" } | Select-Object -First 1
    if ($null -eq $manifestAsset) {
        throw "Release '$ReleaseTag' in '$RepoSlug' does not contain manifest.json yet."
    }

    $assetHeaders = Get-RequestHeaders -AuthToken $AuthToken
    $assetHeaders["Accept"] = "application/octet-stream"
    $assetUrl = if ([string]::IsNullOrWhiteSpace($AuthToken)) {
        $manifestAsset.browser_download_url
    } else {
        $manifestAsset.url
    }

    $manifestRaw = Invoke-RestMethod -Uri $assetUrl -Headers $assetHeaders -TimeoutSec 20
    if ($manifestRaw -is [string]) {
        return ($manifestRaw | ConvertFrom-Json)
    }
    return $manifestRaw
}

function Stop-RunningDart {
    $targets = @("dart", "dart-native-host")
    $running = Get-Process -Name $targets -ErrorAction SilentlyContinue
    if ($null -eq $running -or @($running).Count -eq 0) {
        return
    }

    Write-Host "[Dart] Stopping running Dart processes before updating..."
    foreach ($proc in $running) {
        try {
            if ($proc.MainWindowHandle -ne [IntPtr]::Zero) {
                $null = $proc.CloseMainWindow()
            }
        } catch {}
    }

    $deadline = (Get-Date).AddSeconds(5)
    while ((Get-Date) -lt $deadline) {
        $stillAlive = Get-Process -Name $targets -ErrorAction SilentlyContinue
        if ($null -eq $stillAlive -or @($stillAlive).Count -eq 0) {
            return
        }
        Start-Sleep -Milliseconds 250
    }

    $stillAlive = Get-Process -Name $targets -ErrorAction SilentlyContinue
    if ($null -ne $stillAlive) {
        $stillAlive | Stop-Process -Force -ErrorAction SilentlyContinue
        Start-Sleep -Milliseconds 400
    }
}

function Invoke-DevUpdate {
    param(
        [string]$RepoSlug,
        [string]$TargetDir,
        [string]$ReleaseTag,
        [string]$AuthToken,
        [switch]$SkipLaunch,
        [switch]$ForceUpdate
    )

    New-Item -ItemType Directory -Path $TargetDir -Force | Out-Null
    $shaMarker = Join-Path $TargetDir ".dev-sha"
    $exePath = Join-Path $TargetDir "dart.exe"

    $manifest = Get-DevManifest -RepoSlug $RepoSlug -ReleaseTag $ReleaseTag -AuthToken $AuthToken
    $remoteCommit = [string]$manifest.commit
    $shortCommit = if ($manifest.short_commit) { [string]$manifest.short_commit } else { $remoteCommit.Substring(0, [Math]::Min(7, $remoteCommit.Length)) }
    $localCommit = if (Test-Path $shaMarker) { (Get-Content $shaMarker -Raw).Trim() } else { "" }

    if (-not $ForceUpdate -and $localCommit -eq $remoteCommit -and (Test-Path $exePath)) {
        $ts = Get-Date -Format "HH:mm:ss"
        Write-Host "[$ts] Up to date ($shortCommit)."
        return $false
    }

    Write-Host "[Dart] Downloading dev build $shortCommit ($($manifest.commit_message))..."

    $tempRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("dart-update-" + [Guid]::NewGuid().ToString("N"))
    New-Item -ItemType Directory -Path $tempRoot -Force | Out-Null
    try {
        $zipPath = Join-Path $tempRoot "dart-dev-win64.zip"

        $dlUrl = [string]$manifest.download_url
        $dlHeaders = Get-RequestHeaders -AuthToken $AuthToken
        if (-not [string]::IsNullOrWhiteSpace($AuthToken)) {
            $apiUrl = "https://api.github.com/repos/$RepoSlug/releases/tags/$ReleaseTag"
            $release = Invoke-RestMethod -Uri $apiUrl -Headers (Get-RequestHeaders -AuthToken $AuthToken -JsonApi) -TimeoutSec 20
            $zipAsset = $release.assets | Where-Object { $_.name -eq "dart-dev-win64.zip" } | Select-Object -First 1
            if ($null -eq $zipAsset) {
                throw "Release '$ReleaseTag' does not contain dart-dev-win64.zip."
            }
            $dlUrl = $zipAsset.url
            $dlHeaders["Accept"] = "application/octet-stream"
        }

        Invoke-WebRequest -Uri $dlUrl -Headers $dlHeaders -OutFile $zipPath -TimeoutSec 120

        if ($manifest.sha256) {
            $actualHash = (Get-FileHash $zipPath -Algorithm SHA256).Hash.ToLowerInvariant()
            $expectedHash = ([string]$manifest.sha256).ToLowerInvariant()
            if ($actualHash -ne $expectedHash) {
                throw "SHA-256 verification failed! Expected $expectedHash, got $actualHash."
            }
        }

        $stageDir = Join-Path $tempRoot "stage"
        Expand-Archive -Path $zipPath -DestinationPath $stageDir -Force

        Stop-RunningDart

        $extDest = Join-Path $TargetDir "extension"
        if (Test-Path $extDest) {
            Remove-Item $extDest -Recurse -Force
        }
        Copy-Item -Path (Join-Path $stageDir "*") -Destination $TargetDir -Recurse -Force

        Set-Content -Path $shaMarker -Value $remoteCommit -Encoding ASCII
        Write-Host "[Dart] Updated $TargetDir to $shortCommit."

        if (-not $SkipLaunch -and (Test-Path $exePath)) {
            Start-Process -FilePath $exePath -WorkingDirectory $TargetDir | Out-Null
            Write-Host "[Dart] Launched $exePath."
        }
        return $true
    } finally {
        if (Test-Path $tempRoot) {
            Remove-Item $tempRoot -Recurse -Force -ErrorAction SilentlyContinue
        }
    }
}

$resolvedRepo = Resolve-GitHubRepo -ExplicitRepo $Repo
Write-Host "[Dart] Watching repo '$resolvedRepo' (tag '$Tag') -> '$InstallDir'"

if (-not $Watch) {
    $null = Invoke-DevUpdate -RepoSlug $resolvedRepo -TargetDir $InstallDir -ReleaseTag $Tag -AuthToken $Token -SkipLaunch:$NoLaunch -ForceUpdate:$Force
    exit 0
}

$firstRun = $true
while ($true) {
    try {
        $forceNow = ($firstRun -and $Force)
        $null = Invoke-DevUpdate -RepoSlug $resolvedRepo -TargetDir $InstallDir -ReleaseTag $Tag -AuthToken $Token -SkipLaunch:$NoLaunch -ForceUpdate:$forceNow
        $firstRun = $false
    } catch {
        $ts = Get-Date -Format "HH:mm:ss"
        Write-Warning "[$ts] Update check failed: $($_.Exception.Message)"
    }
    Start-Sleep -Seconds ([Math]::Max(15, $IntervalSeconds))
}
