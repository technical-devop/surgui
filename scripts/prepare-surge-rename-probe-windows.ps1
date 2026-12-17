$ErrorActionPreference = 'Stop'

$Version = (Get-Content "$PSScriptRoot\..\third-party\surge\SURGE_VERSION" -Raw).Trim()
$ExpectedSha = (Get-Content "$PSScriptRoot\..\third-party\surge\SURGE_SHA256" -Raw).Trim().ToLowerInvariant()
$CodeloadUrl = "https://codeload.github.com/SurgeDM/Surge/tar.gz/refs/tags/$Version"

$RepoRoot = (Resolve-Path "$PSScriptRoot\..").Path
$Stage = Join-Path $RepoRoot '.surge-stage'
$Patch = Join-Path $RepoRoot 'third-party\surge\surge-bind-loopback.patch'
$CollisionPatch = Join-Path $RepoRoot 'third-party\surge\surge-collision-naming.patch'
$ReplacePatch = Join-Path $RepoRoot 'third-party\surge\surge-collision-replace.patch'
$PromptPatch = Join-Path $RepoRoot 'third-party\surge\surge-collision-prompt.patch'
$HelperSource = Join-Path $RepoRoot 'third-party\surge\windows-go-rename-probe_test.go'
$CommittedLicense = Join-Path $RepoRoot 'src-tauri\resources\Surge-LICENSE'

New-Item -ItemType Directory -Force -Path $Stage | Out-Null
if ($Stage -ne (Join-Path $RepoRoot '.surge-stage')) {
  throw 'Staging dir escaped repo confinement.'
}
if ($Version -notmatch '^[A-Za-z0-9._-]+$') {
  throw 'Unsafe pinned version.'
}

$RunDir = $null
for ($i = 0; $i -lt 10 -and $null -eq $RunDir; $i++) {
  $Candidate = Join-Path $Stage ('rename-probe-' + [System.Guid]::NewGuid().ToString('N'))
  if (Test-Path -LiteralPath $Candidate) { continue }
  try {
    New-Item -ItemType Directory -Path $Candidate -ErrorAction Stop | Out-Null
    $RunDir = $Candidate
  } catch {
    if (Test-Path -LiteralPath $Candidate) { continue }
    throw 'Failed to create probe staging directory.'
  }
}
if ($null -eq $RunDir) {
  throw 'Failed to create unique probe staging directory.'
}
$RunPrefix = $RunDir + [System.IO.Path]::DirectorySeparatorChar
if (-not $RunDir.StartsWith($Stage + [System.IO.Path]::DirectorySeparatorChar, [System.StringComparison]::OrdinalIgnoreCase)) {
  throw 'Probe staging directory escaped confinement.'
}

$Archive = Join-Path $RunDir "surge-$Version.tar.gz"
$SrcParent = Join-Path $RunDir 'src'
$SrcDir = Join-Path $SrcParent ('Surge-' + $Version.TrimStart('v'))
$SandboxTmp = Join-Path $RunDir 'sandbox-tmp'
$GoTmp = Join-Path $RunDir 'gotmp'
$GoCache = Join-Path $RunDir 'gocache'
$GoModCache = Join-Path $RunDir 'gomodcache'
$GoPathDir = Join-Path $RunDir 'gopath'
$HelperDest = Join-Path $SrcDir 'internal\orchestrator\surgui_windows_go_rename_probe_test.go'
$HelperDir = Join-Path $RunDir 'helper-bin'
$HelperExe = Join-Path $HelperDir 'surgui-go-rename-probe.exe'

foreach ($p in @($Archive, $SrcParent, $SrcDir, $SandboxTmp, $GoTmp, $GoCache, $GoModCache, $GoPathDir, $HelperDest, $HelperDir, $HelperExe)) {
  if (-not $p.StartsWith($RunPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
    throw 'Probe path escaped confinement.'
  }
  if (Test-Path -LiteralPath $p) {
    throw 'Probe staging path already exists.'
  }
}

New-Item -ItemType Directory -Path $SrcParent | Out-Null
New-Item -ItemType Directory -Path $SandboxTmp | Out-Null
New-Item -ItemType Directory -Path $GoTmp | Out-Null
New-Item -ItemType Directory -Path $GoCache | Out-Null
New-Item -ItemType Directory -Path $GoModCache | Out-Null
New-Item -ItemType Directory -Path $GoPathDir | Out-Null
New-Item -ItemType Directory -Path $HelperDir | Out-Null

$env:TMPDIR = $SandboxTmp
$env:TMP = $SandboxTmp
$env:TEMP = $SandboxTmp
$env:GOTMPDIR = $GoTmp
$env:GOCACHE = $GoCache
$env:GOMODCACHE = $GoModCache
$env:GOPATH = $GoPathDir

$curlOutput = & curl.exe -sS --fail --retry 3 --max-time 300 -o $Archive $CodeloadUrl 2>&1
if ($LASTEXITCODE -ne 0) {
  throw 'Pinned Surge source download failed.'
}

$ActualSha = (Get-FileHash -Path $Archive -Algorithm SHA256).Hash.ToLowerInvariant()
if ($ActualSha -ne $ExpectedSha) {
  throw 'Pinned Surge source SHA-256 mismatch.'
}

$tarOutput = & tar -xzf $Archive -C $SrcParent 2>&1
if ($LASTEXITCODE -ne 0) {
  throw 'Pinned Surge source extraction failed.'
}
if (-not (Test-Path -LiteralPath (Join-Path $SrcDir 'go.mod'))) {
  throw 'Pinned Surge source root missing.'
}

$UpstreamLicense = Join-Path $SrcDir 'LICENSE'
$UpstreamBytes = [System.IO.File]::ReadAllBytes($UpstreamLicense)
$CommittedBytes = [System.IO.File]::ReadAllBytes($CommittedLicense)
if ($UpstreamBytes.Length -ne $CommittedBytes.Length) {
  throw 'Upstream license mismatch.'
}
for ($i = 0; $i -lt $UpstreamBytes.Length; $i++) {
  if ($UpstreamBytes[$i] -ne $CommittedBytes[$i]) {
    throw 'Upstream license mismatch.'
  }
}

foreach ($PatchFile in @($Patch, $CollisionPatch, $ReplacePatch, $PromptPatch)) {
  if (Select-String -Path $PatchFile -Pattern '^diff --git' -Quiet) {
    throw 'Patch contains forbidden diff --git header.'
  }
}

$PatchLabels = @(
  @{ Label = 'loopback'; Path = $Patch },
  @{ Label = 'naming'; Path = $CollisionPatch },
  @{ Label = 'replace'; Path = $ReplacePatch },
  @{ Label = 'prompt'; Path = $PromptPatch }
)
Push-Location $SrcDir
try {
  foreach ($entry in $PatchLabels) {
    $checkOutput = & git -c core.autocrlf=false apply --check $entry.Path 2>&1
    if ($LASTEXITCODE -ne 0) {
      throw "Patch check failed: $($entry.Label)"
    }
    $applyOutput = & git -c core.autocrlf=false apply $entry.Path 2>&1
    if ($LASTEXITCODE -ne 0) {
      throw "Patch apply failed: $($entry.Label)"
    }
  }
} finally {
  Pop-Location
}

$EventsFile = Join-Path $SrcDir 'internal\orchestrator\events.go'
$FileWin = Join-Path $SrcDir 'internal\orchestrator\file_windows.go'
$RenameNoReplace = Join-Path $SrcDir 'internal\utils\rename_noreplace.go'
$RenameWin = Join-Path $SrcDir 'internal\utils\rename_noreplace_windows.go'
$RecoveryFile = Join-Path $SrcDir 'internal\orchestrator\replacement_recovery.go'

$RequiredMarkers = @(
  @{ File = $EventsFile; Text = 'renameArtifactNoReplace    = utils.RenameNoReplace' },
  @{ File = $EventsFile; Text = 'renameCompletedFile        = retryRename' },
  @{ File = $EventsFile; Text = 'func finalizeCompletedFile(finalPath string) error' },
  @{ File = $EventsFile; Text = 'func finalizeArtifact(path string, policy types.ArtifactPolicy) error' },
  @{ File = $FileWin; Text = 'func retryRename(oldpath, newpath string) error' },
  @{ File = $FileWin; Text = 'err = os.Rename(oldpath, newpath)' },
  @{ File = $RenameNoReplace; Text = 'func RenameNoReplace(from, to string) error' },
  @{ File = $RenameWin; Text = 'windows.MoveFileEx(source, target, windows.MOVEFILE_WRITE_THROUGH)' },
  @{ File = $RecoveryFile; Text = 'func finalizeArtifactReplaceWithRecovery(jobID, marker, path string, expected os.FileInfo) error' }
)
foreach ($marker in $RequiredMarkers) {
  if (-not (Test-Path -LiteralPath $marker.File -PathType Leaf)) {
    throw 'Expected patched Surge rename source file missing.'
  }
  if (-not (Select-String -LiteralPath $marker.File -Pattern $marker.Text -SimpleMatch -Quiet)) {
    throw 'Expected patched Surge rename function marker missing.'
  }
}

if (-not (Test-Path -LiteralPath $HelperSource -PathType Leaf)) {
  throw 'Go rename probe helper source missing.'
}
if (Test-Path -LiteralPath $HelperDest) {
  throw 'Staged Go rename probe helper destination already exists.'
}
Copy-Item -LiteralPath $HelperSource -Destination $HelperDest -ErrorAction Stop
$SourceHash = (Get-FileHash -LiteralPath $HelperSource -Algorithm SHA256).Hash
$DestHash = (Get-FileHash -LiteralPath $HelperDest -Algorithm SHA256).Hash
if ($SourceHash -ne $DestHash) {
  throw 'Staged Go rename probe helper copy mismatch.'
}

Push-Location $SrcDir
try {
  $env:CGO_ENABLED = '0'
  $env:GOTOOLCHAIN = 'local'
  $env:GOOS = 'windows'
  $env:GOARCH = 'amd64'
  $env:GOMAXPROCS = '2'
  $env:GOMEMLIMIT = '2GiB'
  $env:GOFLAGS = '-trimpath'
  $env:TMPDIR = $SandboxTmp
  $env:TMP = $SandboxTmp
  $env:TEMP = $SandboxTmp
  $env:GOTMPDIR = $GoTmp
  $env:GOCACHE = $GoCache
  $env:GOMODCACHE = $GoModCache
  $env:GOPATH = $GoPathDir
  $goOutput = & go test -c -o $HelperExe ./internal/orchestrator 2>&1
  $goExit = $LASTEXITCODE
  if ($goExit -ne 0) {
    throw "Go rename probe helper compilation failed (exit=$goExit)."
  }
} finally {
  Pop-Location
}

if (-not (Test-Path -LiteralPath $HelperExe -PathType Leaf)) {
  throw 'Go rename probe helper binary missing.'
}
if (-not [string]::IsNullOrWhiteSpace($env:GITHUB_OUTPUT)) {
  Add-Content -Path $env:GITHUB_OUTPUT -Value ("helper_path=" + $HelperExe)
}
Write-Host 'Surge rename probe helper prepared'
