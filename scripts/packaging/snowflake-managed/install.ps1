#Requires -Version 5.1
# Copyright (c) 2024 Snowflake Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

<#
.SYNOPSIS
    Installs the snowflake-managed distribution of Snowflake CLI on Windows.

.DESCRIPTION
    Downloads and installs the latest stable snowflake-managed Snowflake CLI.
    The binary is installed to %LOCALAPPDATA%\snowflake-cli\<version>\snow.exe.
    Shims live in %LOCALAPPDATA%\snowflake-cli\bin\ (snow.cmd and a POSIX snow
    for Git Bash). Releng copies this file to
    https://sfc-repo.snowflakecomputing.com/snowflake-cli/install.ps1

    Override install root with SNOWFLAKE_CLI_MANAGED_HOME.
    Override repo base with SNOWFLAKE_CLI_MANAGED_REPO.
    NON_INTERACTIVE / SKIP_PATH_PROMPT skip the PATH prompt (CI).

    Pin a release with -Version / --version, or SNOWFLAKE_CLI_VERSION.
    Pass -NoAutoUpgrade / --no-auto-upgrade so a pin is not replaced by
    auto-upgrade on the next snow invocation (writes cli.auto_upgrade = false).

.EXAMPLE
    irm https://sfc-repo.snowflakecomputing.com/snowflake-cli/install.ps1 | iex

.EXAMPLE
    .\install.ps1 -Version 3.29.0 -NoAutoUpgrade
#>

$ErrorActionPreference = "Stop"

$BinaryName = "snow.exe"
$DefaultRepoBase = "https://sfc-repo.snowflakecomputing.com/snowflake-cli"
$PointerName = "stable_version.txt"
$ManifestName = "manifest.json"
$ManifestSigName = "manifest.json.sig"
# Optional pin. CLI -Version/--version overrides SNOWFLAKE_CLI_VERSION.
$script:RequestedVersion = $env:SNOWFLAKE_CLI_VERSION
# $true = write cli.auto_upgrade = false to the user config.toml (-NoAutoUpgrade)
$script:DisableAutoUpgrade = $false
# Opt-in gate for the interactive coding-agent skill prompt (-EnableSkillInstall / SNOWFLAKE_CLI_ENABLE_SKILL_INSTALL).
$script:EnableSkillInstall = $false
# RSA-4096 n/e matching managed_manifest.pub.pem (PowerShell 5.1 has no ImportFromPem).
$ManifestModulusB64 = "mecfO6u7BbYw16AHXhDyMOGlJop5LZ08eZrsVswXlps+19CtIEJQQJZPjTKDAqDay0+TpNfj0ErberXW4pRlWTHV1IsRrMBZQwj+Rx7wfcIBCnctMvXVinCTQxDCG6QVEIvyntSi/shju7ktWeONGT4deCy7ZnTnE2abtK8sre+sbNAy5UbPiiAWULcoXmmpI/upQhGWDYsugMGdUQAmaA3u/QzoH/PwH8pClZWUJfbid05U51rUV6WzScb6PZP0PK9JYcSVTHZscmGCYkY3LrlCNZ+zMy1JCnp2B0cWzwaHoHFBmAACUMJLHz1NtQyRbHcLekKSgr5CIMMNIZmVrDYYTrGxnqfph6RMCVBd1RuzcXSVZhxTI2o93r0GR/7J+tr1GmY003dfuuWlHsBa+zKA8NyJDCnq7atW96AnnH78VQ+PuwMxEzmkgbi50lmAtGZuBpRtQn5ySWnaVKG1S2qBnPgiPWLJ7r7cViK0ZL5Mk8z0hkLXBDlop9MVea9LV9x1evFDkgoC49Gn5g4ZyqwTODl1tnE7/i47SKfqZl6lTnhbYLlUYYGt1pFmOp8w98ycCNynSFwAKKPr48FJuUCg4ucODyWnSw5d7xVnaUbqiHCj7QgPGWR5ssyFnlYHJD8os319nd/0xgvopeeXnPViy3zvEUsQyDblLYH2jQM="
$ManifestExponentB64 = "AQAB"

function Get-LongPath {
    param([string]$Path)
    return (Get-Item -LiteralPath $Path).FullName
}

function Get-InstallRoot {
    if ($env:SNOWFLAKE_CLI_MANAGED_HOME) {
        return $env:SNOWFLAKE_CLI_MANAGED_HOME.TrimEnd('\', '/')
    }
    $localAppData = Get-LongPath $env:LOCALAPPDATA
    return Join-Path $localAppData "snowflake-cli"
}

function Get-RepoBase {
    if ($env:SNOWFLAKE_CLI_MANAGED_REPO) {
        return $env:SNOWFLAKE_CLI_MANAGED_REPO.TrimEnd('/')
    }
    return $DefaultRepoBase
}

$InstallBaseDir = Get-InstallRoot
$RepoBase = Get-RepoBase

function Write-Success {
    param([string]$Message)
    Write-Host "[OK] $Message" -ForegroundColor Green
}

function Write-ErrorMsg {
    param([string]$Message)
    Write-Host "[ERROR] $Message" -ForegroundColor Red
}

function Write-Info {
    param([string]$Message)
    Write-Host $Message -ForegroundColor Cyan
}

function Show-Usage {
    Write-Host @"
Usage: install.ps1 [options]

Install the snowflake-managed Snowflake CLI distribution.

Options:
  -Version <ver> / --version <ver>   Install this release (e.g. 3.29.0).
                                     Default: latest stable. Overrides
                                     SNOWFLAKE_CLI_VERSION.
  -NoAutoUpgrade / --no-auto-upgrade Set cli.auto_upgrade = false in the user
                                     config.toml. Use with -Version so a pin is
                                     not replaced by auto-upgrade.
  -h / --help                        Show this help.

Environment:
  SNOWFLAKE_CLI_VERSION       Default version pin when -Version is omitted.
  SNOWFLAKE_CLI_MANAGED_HOME  Install root.
  SNOWFLAKE_CLI_MANAGED_REPO  Repository base URL (tests/support).
  NON_INTERACTIVE             Skip interactive prompts.
  SKIP_PATH_PROMPT            Do not edit user PATH.

Examples:
  irm https://sfc-repo.snowflakecomputing.com/snowflake-cli/install.ps1 | iex
  .\install.ps1 -Version 3.29.0 -NoAutoUpgrade
  & ([scriptblock]::Create((irm .../install.ps1))) -Version 3.29.0 -NoAutoUpgrade
  `$env:SNOWFLAKE_CLI_VERSION='3.29.0'; irm .../install.ps1 | iex
"@
}

function Parse-InstallArgs {
    param([object[]]$ArgList)

    for ($i = 0; $i -lt $ArgList.Count; $i++) {
        $arg = [string]$ArgList[$i]
        switch -Regex ($arg) {
            '^(?i)(-h|--help|/\?)$' {
                Show-Usage
                exit 0
            }
            '^(?i)(--version|-Version|-v)$' {
                if ($i + 1 -ge $ArgList.Count) {
                    Write-ErrorMsg "$arg requires a value"
                    Show-Usage
                    exit 1
                }
                $script:RequestedVersion = [string]$ArgList[++$i]
                if ([string]::IsNullOrWhiteSpace($script:RequestedVersion)) {
                    Write-ErrorMsg "$arg requires a value"
                    Show-Usage
                    exit 1
                }
            }
            '^(?i)--version=(.*)$' {
                $script:RequestedVersion = $Matches[1]
                if ([string]::IsNullOrWhiteSpace($script:RequestedVersion)) {
                    Write-ErrorMsg "--version requires a value"
                    Show-Usage
                    exit 1
                }
            }
            '^(?i)(--no-auto-upgrade|-NoAutoUpgrade)$' {
                $script:DisableAutoUpgrade = $true
            }
            '^(?i)(--enable-skill-install|-EnableSkillInstall)$' {
                $script:EnableSkillInstall = $true
            }
            default {
                Write-ErrorMsg "Unknown option: $arg"
                Show-Usage
                exit 1
            }
        }
    }
}

function Get-StableVersion {
    $versionUrl = "$RepoBase/$PointerName"
    try {
        $response = Invoke-WebRequest -Uri $versionUrl -UseBasicParsing
        return $response.Content.Trim()
    }
    catch {
        Write-ErrorMsg "Failed to fetch stable version from $versionUrl"
        Write-ErrorMsg $_.Exception.Message
        exit 1
    }
}

function Resolve-InstallVersion {
    if (-not [string]::IsNullOrWhiteSpace($script:RequestedVersion)) {
        return $script:RequestedVersion.Trim()
    }
    return Get-StableVersion
}

function Write-AutoUpgradeManualHint {
    param([string]$ConfigFile)
    Write-ErrorMsg "Add 'auto_upgrade = false' under [cli] in $ConfigFile yourself, or set SNOWFLAKE_CLI_AUTO_UPGRADE=false, and re-run without -NoAutoUpgrade."
}

# Set [cli].auto_upgrade = false in the config.toml the CLI reads
# (-NoAutoUpgrade). Fails before installing when the file cannot be edited
# safely, so a pin is never silently left upgradable.
function Disable-AutoUpgradeConfig {
    $Value = 'false'
    $configDir = Get-SnowflakeConfigDirectory
    New-Item -ItemType Directory -Path $configDir -Force | Out-Null
    $configFile = Join-Path $configDir "config.toml"
    # Latin-1 maps every byte to one char, so existing content round-trips
    # unchanged whatever its encoding, and no BOM is written (TOML parsers
    # used by the CLI reject a BOM).
    $encoding = [System.Text.Encoding]::GetEncoding(28591)

    $item = Get-Item -LiteralPath $configFile -Force -ErrorAction SilentlyContinue
    if ($item -and $item.LinkType) {
        Write-ErrorMsg "$configFile is a symlink; not editing it."
        Write-AutoUpgradeManualHint $configFile
        exit 1
    }

    if (-not $item -or $item.Length -eq 0) {
        [System.IO.File]::WriteAllText($configFile, "[cli]`nauto_upgrade = $Value`n", $encoding)
        Protect-SnowflakeConfigFile $configFile
        Write-Success "Set cli.auto_upgrade = $Value in $configFile"
        return
    }

    $text = [System.IO.File]::ReadAllText($configFile, $encoding)
    $eol = if ($text -match "`r`n") { "`r`n" } else { "`n" }
    $lines = $text -split "`r?`n"
    if ($lines.Count -gt 0 -and $lines[-1] -eq '') {
        $lines = $lines[0..($lines.Count - 2)]
    }

    $out = New-Object System.Collections.Generic.List[string]
    $inCli = $false
    $atRoot = $true
    $sawCli = $false
    $rootCli = $false
    $done = $false
    $bad = $false
    # Same patterns as install.sh: header keys may be bare, "double" or
    # 'single' quoted, and never contain an unquoted comma.
    $q = '["'']?'
    $cli = "[ \t]*${q}cli${q}[ \t]*"
    $key = '(?:[^"'',]|"[^"]*"|''[^'']*'')+'
    $tail = "[ \t]*(?:#.*)?$"
    $aotRe = "^[ \t]*\[\[$key\]\]$tail"
    $aotCliRe = "^[ \t]*\[\[$cli\]\]$tail"
    $cliRe = "^[ \t]*\[$cli\]$tail"
    $hdrRe = "^[ \t]*\[$key\]$tail"
    $rootAuRe = "^$cli\.[ \t]*${q}auto_upgrade${q}[ \t]*="
    $rootCliRe = "^$cli[.=]"
    $auRe = "^[ \t]*${q}auto_upgrade${q}[ \t]*="
    foreach ($line in $lines) {
        if ($line -cmatch $aotRe) {
            if ($line -cmatch $aotCliRe) { $bad = $true }
            if ($inCli -and -not $done) { $out.Add("auto_upgrade = $Value"); $done = $true }
            $inCli = $false; $atRoot = $false
            $out.Add($line); continue
        }
        if ($line -cmatch $cliRe) {
            $inCli = $true; $atRoot = $false; $sawCli = $true
            $out.Add($line); continue
        }
        if ($line -cmatch $hdrRe) {
            if ($inCli -and -not $done) { $out.Add("auto_upgrade = $Value"); $done = $true }
            $inCli = $false; $atRoot = $false
            $out.Add($line); continue
        }
        if ($atRoot -and $line -cmatch $rootAuRe) {
            $out.Add("cli.auto_upgrade = $Value"); $rootCli = $true; $done = $true
            continue
        }
        if ($atRoot -and $line -cmatch $rootCliRe) { $rootCli = $true }
        if ($inCli -and $line -cmatch $auRe) {
            $out.Add("auto_upgrade = $Value"); $done = $true
            continue
        }
        $out.Add($line)
    }
    if ($inCli -and -not $done) { $out.Add("auto_upgrade = $Value"); $done = $true }
    if ($bad -or ($rootCli -and ($sawCli -or -not $done))) {
        Write-ErrorMsg "Could not set cli.auto_upgrade in $configFile automatically."
        Write-AutoUpgradeManualHint $configFile
        exit 1
    }
    if (-not $done) {
        if ($out.Count -gt 0) { $out.Add("") }
        $out.Add("[cli]")
        $out.Add("auto_upgrade = $Value")
    }

    $tmpFile = Join-Path $configDir (".config.toml." + [System.IO.Path]::GetRandomFileName())
    [System.IO.File]::WriteAllText($tmpFile, (($out -join $eol) + $eol), $encoding)
    Move-Item -LiteralPath $tmpFile -Destination $configFile -Force
    Protect-SnowflakeConfigFile $configFile
    Write-Success "Set cli.auto_upgrade = $Value in $configFile"
}

# Must match src/snowflake/cli/_plugins/upgrade/layout.py validate_version.
function Assert-ManagedVersion {
    param([string]$Version)
    if (
        $Version -notmatch '^[A-Za-z0-9][A-Za-z0-9._-]*$' -or
        $Version -in @('bin', '.current', '.previous')
    ) {
        Write-ErrorMsg "Invalid snowflake-managed version '$Version'. Use a version directory name such as 3.12.0."
        exit 1
    }
}

# Package names from the manifest are used in URLs. Reject path separators so a
# compromised name cannot walk out of the version directory (CWE-22).
function Assert-PackageName {
    param([string]$Name)
    if (
        [string]::IsNullOrWhiteSpace($Name) -or
        $Name -eq '.' -or
        $Name -eq '..' -or
        $Name.Contains('/') -or
        $Name.Contains('\')
    ) {
        Write-ErrorMsg "Invalid package name in manifest: $Name"
        exit 1
    }
}

function Get-UrlEncodedVersion {
    param([string]$Version)
    return $Version -replace '\+', '%2B'
}

function Get-RepoVersionDir {
    param([string]$Version)
    $encodedVersion = Get-UrlEncodedVersion $Version
    return "$RepoBase/$encodedVersion/"
}

function Get-PlatformInfo {
    $os = "windows"
    if ([Environment]::Is64BitOperatingSystem) {
        if ($env:PROCESSOR_ARCHITECTURE -eq "ARM64") {
            $arch = "arm64"
        } else {
            $arch = "amd64"
        }
    } else {
        Write-ErrorMsg "32-bit Windows is not supported"
        exit 1
    }
    return @{ OS = $os; Arch = $arch }
}

function Test-ManifestSignature {
    param([string]$ManifestPath, [string]$SigPath)
    $data = [System.IO.File]::ReadAllBytes((Get-Item -LiteralPath $ManifestPath).FullName)
    $sig = [System.IO.File]::ReadAllBytes((Get-Item -LiteralPath $SigPath).FullName)
    $rsa = New-Object System.Security.Cryptography.RSACryptoServiceProvider
    $params = New-Object System.Security.Cryptography.RSAParameters
    $params.Modulus = [Convert]::FromBase64String($script:ManifestModulusB64)
    $params.Exponent = [Convert]::FromBase64String($script:ManifestExponentB64)
    $rsa.ImportParameters($params)
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $hash = $sha.ComputeHash($data)
        $oid = [System.Security.Cryptography.CryptoConfig]::MapNameToOID("SHA256")
        return $rsa.VerifyHash($hash, $oid, $sig)
    }
    finally {
        $sha.Dispose()
        $rsa.PersistKeyInCsp = $false
        $rsa.Clear()
    }
}

function Get-Manifest {
    param([string]$Version, [string]$TempDir)
    $base = Get-RepoVersionDir $Version
    $manifestUrl = $base + $ManifestName
    $sigUrl = $base + $ManifestSigName
    $manifestPath = Join-Path $TempDir "manifest.json"
    $sigPath = Join-Path $TempDir "manifest.json.sig"
    try {
        Invoke-WebRequest -Uri $manifestUrl -OutFile $manifestPath -UseBasicParsing
    }
    catch {
        Write-ErrorMsg "Failed to download manifest from $manifestUrl"
        Write-ErrorMsg $_.Exception.Message
        exit 1
    }
    try {
        Invoke-WebRequest -Uri $sigUrl -OutFile $sigPath -UseBasicParsing
    }
    catch {
        Write-ErrorMsg "Missing signature for manifest.json. Refusing to install unsigned snowflake-managed package."
        Write-ErrorMsg $_.Exception.Message
        exit 1
    }
    if (-not (Test-ManifestSignature $manifestPath $sigPath)) {
        Write-ErrorMsg "Invalid signature on manifest.json. Refusing to install."
        exit 1
    }
    return (Get-Content -Raw -LiteralPath $manifestPath) | ConvertFrom-Json
}

function Get-PackageInfo {
    param($Manifest, [string]$OS, [string]$Arch)

    $packages = $Manifest.packages
    if (-not $packages.$OS) {
        return $null
    }
    if (-not $packages.$OS.$Arch) {
        return $null
    }

    return @{
        TarName = $packages.$OS.$Arch.name
        Checksum = $packages.$OS.$Arch.checksum
    }
}

# Windows ARM has no published package. Use the x64 package, which Windows runs
# under emulation. A windows/arm64 manifest entry is preferred when one exists.
function Resolve-InstallPackage {
    param($Manifest, $Platform)

    $packageInfo = Get-PackageInfo $Manifest $Platform.OS $Platform.Arch
    if ($packageInfo) {
        return $packageInfo
    }
    if ($Platform.OS -eq "windows" -and $Platform.Arch -eq "arm64") {
        $packageInfo = Get-PackageInfo $Manifest "windows" "amd64"
        if ($packageInfo) {
            Write-Host "No Windows ARM package is published. Installing the x64 package."
            $Platform.Arch = "amd64"
            return $packageInfo
        }
    }
    return $null
}

function Test-Checksum {
    param([string]$FilePath, [string]$ExpectedChecksum)

    $hash = Get-FileHash -Path $FilePath -Algorithm SHA256
    $actualChecksum = $hash.Hash.ToLower()
    $expectedLower = $ExpectedChecksum.ToLower()
    if ($expectedLower.StartsWith("sha256:")) {
        $expectedLower = $expectedLower.Substring(7)
    }

    if ($actualChecksum -ne $expectedLower) {
        Write-ErrorMsg "Checksum mismatch: expected $expectedLower, got $actualChecksum"
        return $false
    }
    return $true
}

function Test-NonInteractive {
    return [string]::IsNullOrEmpty($env:NON_INTERACTIVE) -eq $false
}

function Test-SkipPathPrompt {
    return [string]::IsNullOrEmpty($env:SKIP_PATH_PROMPT) -eq $false
}

function Test-TruthyValue {
    param([string]$Value)
    if ([string]::IsNullOrWhiteSpace($Value)) {
        return $false
    }
    return ($Value.Trim().ToLowerInvariant() -in @("1", "true", "yes", "on"))
}

# Matches is_skills_opt_out_set in src/snowflake/cli/_plugins/skills/manager.py:
# any value outside ("", "0", "false", "no", "off") opts out.
function Test-SkillsOptOut {
    param([string]$Value)
    if ([string]::IsNullOrWhiteSpace($Value)) {
        return $false
    }
    return ($Value.Trim().ToLowerInvariant() -notin @("0", "false", "no", "off"))
}

# Opt-in interactive prompt to install the bundled Snowflake CLI skill for
# coding agents. Hidden behind -EnableSkillInstall / --enable-skill-install or
# SNOWFLAKE_CLI_ENABLE_SKILL_INSTALL=1. Never installs without explicit user
# approval, and never fails the CLI install.
function Prompt-InstallSkill {
    param([string]$SnowCmd)

    $enabled = $script:EnableSkillInstall -or (Test-TruthyValue $env:SNOWFLAKE_CLI_ENABLE_SKILL_INSTALL)
    if (-not $enabled) {
        return
    }
    if (Test-SkillsOptOut $env:SNOWFLAKE_CLI_NO_SKILLS) {
        return
    }
    if ((Test-NonInteractive) -or (-not [string]::IsNullOrEmpty($env:CI))) {
        return
    }
    if ([string]::IsNullOrWhiteSpace($SnowCmd) -or (-not (Test-Path -LiteralPath $SnowCmd))) {
        return
    }

    Write-Host ""
    try {
        $response = Read-Host "Would you like to install the Snowflake CLI skill for coding agents (Cursor, Codex, Claude Code, Gemini CLI, GitHub Copilot)? [y/N]"
    }
    catch {
        return
    }

    if ($response -match '^\s*(?i)y(es)?\s*$') {
        $prevFlag = $env:SNOWFLAKE_CLI_FEATURES_ENABLE_SKILLS_COMMANDS
        $previousErrorAction = $ErrorActionPreference
        try {
            $env:SNOWFLAKE_CLI_FEATURES_ENABLE_SKILLS_COMMANDS = "true"
            $ErrorActionPreference = "Continue"
            & $SnowCmd skills install
            if ($LASTEXITCODE -ne 0) {
                Write-Host "Warning: Could not install the Snowflake CLI skill. You can install it later with 'snow skills install'." -ForegroundColor Yellow
            }
        }
        catch {
            Write-Host "Warning: Could not install the Snowflake CLI skill. You can install it later with 'snow skills install'." -ForegroundColor Yellow
        }
        finally {
            $ErrorActionPreference = $previousErrorAction
            if ($null -eq $prevFlag) {
                Remove-Item Env:SNOWFLAKE_CLI_FEATURES_ENABLE_SKILLS_COMMANDS -ErrorAction SilentlyContinue
            }
            else {
                $env:SNOWFLAKE_CLI_FEATURES_ENABLE_SKILLS_COMMANDS = $prevFlag
            }
        }
    }
    else {
        Write-Host "Skipped Snowflake CLI skill installation."
    }
}

function Add-ToPath {
    param([string]$Directory)

    $currentPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if ($null -eq $currentPath) {
        $currentPath = ""
    }

    $paths = $currentPath -split ';'
    if ($paths -contains $Directory) {
        Write-Success "$Directory is already in PATH"
        return $true
    }

    if (Test-SkipPathPrompt) {
        Write-Host "Skipping PATH configuration (SKIP_PATH_PROMPT is set)"
        Write-Host "This session: add $Directory to PATH to use snow."
        return $false
    }

    $autoAdd = Test-NonInteractive
    if (-not $autoAdd) {
        Write-Host ""
        Write-Host "$Directory needs to be added to your PATH to use snowflake-managed Snowflake CLI." -ForegroundColor Yellow
        $response = Read-Host "Would you like to add it now? [Y/n]"
        $autoAdd = ($response -eq '') -or ($response -match '^[Yy]')
    }

    if ($autoAdd) {
        $newPath = $Directory + ";" + $currentPath
        [Environment]::SetEnvironmentVariable("Path", $newPath, "User")
        $env:Path = $Directory + ";" + $env:Path
        Write-Success "Added $Directory to PATH"
        Write-Host ""
        Write-Info "PATH has been updated. You may need to restart your terminal for changes to take effect."
        return $true
    }

    Write-Host ""
    Write-Host "To use Snowflake CLI, add this directory to your PATH manually:" -ForegroundColor Yellow
    Write-Host "    $Directory" -ForegroundColor Green
    return $false
}

function New-ManagedShims {
    param([string]$VersionDir)

    $binDir = Join-Path $InstallBaseDir "bin"
    if (-not (Test-Path $binDir)) {
        New-Item -ItemType Directory -Path $binDir -Force | Out-Null
    }

    $binary = Join-Path $VersionDir $BinaryName
    $cmdPath = Join-Path $binDir "snow.cmd"
    $cmdContent = "@echo off`r`n`"$binary`" %*`r`n"
    Set-Content -Path $cmdPath -Value $cmdContent -NoNewline -Encoding ASCII

    $posixPath = Join-Path $binDir "snow"
    $posixTarget = ($binary -replace '\\', '/')
    $posixContent = "#!/bin/sh`nexec `"$posixTarget`" `"`$@`"`n"
    Set-Content -Path $posixPath -Value $posixContent -NoNewline -Encoding ASCII
    return $binDir
}

function Write-Pointer {
    param([string]$Name, [string]$Value)
    $path = Join-Path $InstallBaseDir $Name
    Set-Content -Path $path -Value "$Value`n" -NoNewline -Encoding ASCII
}

function Read-Pointer {
    param([string]$Name)
    $path = Join-Path $InstallBaseDir $Name
    if (Test-Path -LiteralPath $path) {
        return (Get-Content -LiteralPath $path -Raw).Trim()
    }
    return $null
}

function Remove-DirectoryBestEffort {
    param([string]$Directory)

    if ([string]::IsNullOrWhiteSpace($Directory)) {
        return
    }

    try {
        if (Test-Path -LiteralPath $Directory) {
            Remove-Item -LiteralPath $Directory -Recurse -Force -ErrorAction Stop
            return
        }
    } catch {
        try {
            cmd /d /c "rd /s /q `"$Directory`"" 2>$null
        } catch {
            # Best-effort cleanup.
        }
    }
}

function Get-PayloadDirectory {
    param([string]$ExtractDir)

    $direct = Join-Path $ExtractDir $BinaryName
    if (Test-Path -LiteralPath $direct) {
        return $ExtractDir
    }

    $dirs = @(Get-ChildItem -Path $ExtractDir -Directory)
    if ($dirs.Count -eq 1) {
        $nested = Join-Path $dirs[0].FullName $BinaryName
        if (Test-Path -LiteralPath $nested) {
            return $dirs[0].FullName
        }
    }

    Write-ErrorMsg "Tarball does not contain $BinaryName at the root or in a single top-level directory."
    exit 1
}

# Match snowflake.connector.sf_dirs: an existing SNOWFLAKE_HOME, or ~/.snowflake
# when that directory exists, otherwise the platformdirs config directory.
function Get-SnowflakeConfigDirectory {
    $candidate = if ($env:SNOWFLAKE_HOME) { $env:SNOWFLAKE_HOME } else { Join-Path $env:USERPROFILE ".snowflake" }
    if (Test-Path -LiteralPath $candidate -PathType Container) {
        return $candidate
    }
    return Join-Path $env:LOCALAPPDATA "snowflake"
}

function Test-OwnedByCurrentUser {
    param([string]$Path)
    try {
        $owner = (Get-Acl -LiteralPath $Path).Owner
    }
    catch {
        return $false
    }
    $me = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
    return ($owner -eq $me)
}

# A previous install often leaves connections.toml readable by other accounts.
# Reset the DACL to the current user only. Skip symlinks. Do not fail the
# install when icacls cannot change a file this user does not own.
function Protect-SnowflakeConfigFile {
    param([string]$Path)
    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) { return }
    $item = Get-Item -LiteralPath $Path -Force
    if ($item.LinkType) { return }
    if (-not (Test-OwnedByCurrentUser $Path)) { return }

    $before = (& icacls.exe $Path | Out-String)
    $me = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    & icacls.exe $Path /inheritance:r /grant:r "${me}:(F)" | Out-Null
    if ($LASTEXITCODE -ne 0) {
        $ErrorActionPreference = $previous
        return
    }
    foreach ($principal in @(
            "Everyone",
            "Users",
            "BUILTIN\Users",
            "Authenticated Users",
            "NT AUTHORITY\Authenticated Users"
        )) {
        & icacls.exe $Path /remove:g $principal | Out-Null
    }
    $ErrorActionPreference = $previous
    $after = (& icacls.exe $Path | Out-String)
    if ($before -ne $after) {
        Write-Success "Restricted permissions on $Path"
    }
}

function Protect-SnowflakeConfigFiles {
    $configDir = Get-SnowflakeConfigDirectory
    Protect-SnowflakeConfigFile (Join-Path $configDir "connections.toml")
    Protect-SnowflakeConfigFile (Join-Path $configDir "config.toml")
}

function Invoke-SnowflakeCliInstall {
    Parse-InstallArgs -ArgList $args

    Write-Host ""
    Write-Host "Installing snowflake-managed Snowflake CLI for Windows..." -ForegroundColor Cyan
    Write-Host ""

    $platform = Get-PlatformInfo
    Write-Host "Platform: $($platform.OS)-$($platform.Arch)"

    if (-not [string]::IsNullOrWhiteSpace($script:RequestedVersion)) {
        Write-Host "Using pinned version $($script:RequestedVersion.Trim())..."
    }
    else {
        Write-Host "Fetching latest version..."
    }
    $version = Resolve-InstallVersion
    if ([string]::IsNullOrWhiteSpace($version)) {
        Write-ErrorMsg "Failed to determine the snowflake-managed version of Snowflake CLI to install"
        exit 1
    }
    Assert-ManagedVersion $version
    Write-Success "Version: $version"

    $randomNum = Get-Random
    $tempDir = Join-Path (Get-LongPath $env:TEMP) "snowflake-cli-install-$randomNum"
    New-Item -ItemType Directory -Path $tempDir -Force | Out-Null

    try {
        Write-Host "Downloading manifest..."
        $manifest = Get-Manifest $version $tempDir

        $packageInfo = Resolve-InstallPackage $manifest $platform
        if (-not $packageInfo) {
            Write-ErrorMsg "Snowflake CLI is not available for your platform: $($platform.OS)-$($platform.Arch)"
            exit 1
        }

        $tarName = $packageInfo.TarName
        $expectedChecksum = $packageInfo.Checksum
        Assert-PackageName $tarName
        Write-Success "Found package: $tarName"

        $baseUrl = Get-RepoVersionDir $version
        $encodedTarName = Get-UrlEncodedVersion $tarName
        $tarUrl = $baseUrl + $encodedTarName
        $tarPath = Join-Path $tempDir "package.tar.gz"

        Write-Host "Downloading Snowflake CLI from $tarUrl ..."
        $ProgressPreference = 'SilentlyContinue'
        Invoke-WebRequest -Uri $tarUrl -OutFile $tarPath -UseBasicParsing
        $ProgressPreference = 'Continue'
        Write-Success "Downloaded successfully"

        Write-Host "Verifying checksum..."
        if (-not (Test-Checksum $tarPath $expectedChecksum)) {
            Write-ErrorMsg "Checksum verification failed. Refusing to install."
            exit 1
        }
        Write-Success "Checksum verified"

        Write-Host "Extracting..."
        $extractDir = Join-Path $tempDir "extracted"
        New-Item -ItemType Directory -Path $extractDir -Force | Out-Null

        Push-Location $extractDir
        $ErrorActionPreference = "Continue"
        $tarOutput = & tar -xzf $tarPath 2>&1
        $ErrorActionPreference = "Stop"
        $extractedCount = (Get-ChildItem -Path $extractDir -Recurse -File -ErrorAction SilentlyContinue).Count
        if ($extractedCount -eq 0) {
            Write-ErrorMsg "Extraction failed - no files extracted"
            Write-Host $tarOutput
            Pop-Location
            exit 1
        }
        Pop-Location

        $payload = Get-PayloadDirectory $extractDir
        $binaryPath = Join-Path $payload $BinaryName
        if (-not (Test-Path $binaryPath)) {
            Write-ErrorMsg "Binary '$BinaryName' not found in extracted package"
            exit 1
        }
        Write-Success "Extracted successfully"

        if ($script:DisableAutoUpgrade) {
            Disable-AutoUpgradeConfig
        }

        $installDir = Join-Path $InstallBaseDir $version
        Remove-DirectoryBestEffort $installDir
        New-Item -ItemType Directory -Path $InstallBaseDir -Force | Out-Null
        New-Item -ItemType Directory -Path $installDir -Force | Out-Null
        Copy-Item -Path (Join-Path $payload "*") -Destination $installDir -Recurse -Force

        $previous = Read-Pointer ".current"
        if ($previous -and ($previous -ne $version)) {
            Write-Pointer ".previous" $previous
        }
        Write-Pointer ".current" $version

        $binDir = New-ManagedShims $installDir
        Write-Success "Installed Snowflake CLI v$version"

        Add-ToPath $binDir

        # Before the smoke test, so a config file left readable by other
        # accounts does not make that first snow --version fail.
        Protect-SnowflakeConfigFiles

        $installedBinary = Join-Path $installDir $BinaryName
        $cmdShim = Join-Path $binDir "snow.cmd"
        if (Test-Path $cmdShim) {
            $smoke = & $cmdShim --version 2>&1
            if ($LASTEXITCODE -ne 0 -and "$smoke" -match "GLIBC|cannot open shared object|Exec format error") {
                Write-ErrorMsg "Binary is not compatible with this system:"
                Write-Host $smoke
                exit 1
            }
        }

        Prompt-InstallSkill $cmdShim

        Write-Host ""
        Write-Host "Installation complete!" -ForegroundColor Green
        Write-Host ""
        Write-Info "You can now use Snowflake CLI via 'snow'."
        Write-Host "Installed binary: $installedBinary" -ForegroundColor Gray
        Write-Host "Shim directory: $binDir" -ForegroundColor Gray
        Write-Host ""
        Write-Host "If you're using an IDE, restart it to apply the updated PATH." -ForegroundColor Yellow
        Write-Host ""
    }
    finally {
        Remove-DirectoryBestEffort $tempDir
    }
}

Invoke-SnowflakeCliInstall @args
