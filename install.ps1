# Installs the autobus CLI on Windows, or brings it up to date:
#
#   irm https://raw.githubusercontent.com/fiorix/autobus/main/install.ps1 | iex
#
# Downloads the newest release for this machine, compares it with the release
# SHA256SUMS, and puts autobus.exe into %LOCALAPPDATA%\autobus\bin. On Windows,
# autobus provides the client and cluster admin CLI; running a node requires
# Linux.
#
#   AUTOBUS_VERSION       a release tag such as v0.2.0, otherwise the newest
#   AUTOBUS_INSTALL_DIR   where to put autobus.exe, otherwise %LOCALAPPDATA%\autobus\bin
#   AUTOBUS_RELEASES_URL  where the releases are, otherwise at GitHub

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

function Write-Say {
    param([string]$Message)
    [Console]::Error.WriteLine("autobus install: $Message")
}

function Stop-Install {
    param([string]$Message)
    Write-Say $Message
    exit 1
}

function Get-Processor {
    $arch = $null
    if ($env:AUTOBUS_ARCH) {
        $arch = $env:AUTOBUS_ARCH
    }
    else {
        try {
            $arch = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString()
        }
        catch {
            $arch = $env:PROCESSOR_ARCHITECTURE
        }
    }
    switch ($arch.ToUpperInvariant()) {
        'X64' { return 'x86_64' }
        'AMD64' { return 'x86_64' }
        'X86_64' { return 'x86_64' }
        'ARM64' { return 'aarch64' }
        'AARCH64' { return 'aarch64' }
        default {
            Stop-Install "there is no program for the processor $arch, only for x86_64 and aarch64"
        }
    }
}

function Invoke-Download {
    param(
        [string]$Url,
        [string]$OutFile
    )
    $attempts = 3
    for ($i = 1; $i -le $attempts; $i++) {
        try {
            $oldProgress = $ProgressPreference
            $ProgressPreference = 'SilentlyContinue'
            try {
                Invoke-WebRequest -UseBasicParsing -Uri $Url -OutFile $OutFile
            }
            finally {
                $ProgressPreference = $oldProgress
            }
            return
        }
        catch {
            if ($i -eq $attempts) {
                Stop-Install "cannot download $Url"
            }
            Start-Sleep -Milliseconds 500
        }
    }
}

function Install-Autobus {
    $processor = Get-Processor

    $releases = if ($env:AUTOBUS_RELEASES_URL) { $env:AUTOBUS_RELEASES_URL.TrimEnd('/') } else { 'https://github.com/fiorix/autobus/releases' }
    $version = if ($env:AUTOBUS_VERSION) { $env:AUTOBUS_VERSION } else { 'latest' }
    $from = if ($version -eq 'latest') {
        "$releases/latest/download"
    }
    else {
        "$releases/download/$version"
    }

    if ($env:AUTOBUS_INSTALL_DIR) {
        $dir = $env:AUTOBUS_INSTALL_DIR
    }
    elseif ($env:LOCALAPPDATA) {
        $dir = Join-Path $env:LOCALAPPDATA 'autobus\bin'
    }
    else {
        Stop-Install 'LOCALAPPDATA is not set, so name a folder in AUTOBUS_INSTALL_DIR'
    }

    $work = Join-Path ([System.IO.Path]::GetTempPath()) ("autobus-install-" + [guid]::NewGuid().ToString('N'))
    $staged = $null
    New-Item -ItemType Directory -Force -Path $work | Out-Null

    try {
        $archive = "autobus-windows-$processor.zip"
        $archivePath = Join-Path $work $archive
        $sumsPath = Join-Path $work 'SHA256SUMS'

        Invoke-Download "$from/$archive" $archivePath
        Invoke-Download "$from/SHA256SUMS" $sumsPath

        $wanted = $null
        foreach ($line in Get-Content -Path $sumsPath) {
            if ($line -match '^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$') {
                if ($Matches[2] -eq $archive) {
                    $wanted = $Matches[1].ToLowerInvariant()
                    break
                }
            }
        }
        if (-not $wanted) {
            Stop-Install "the release has no checksum for $archive"
        }

        $found = (Get-FileHash -Path $archivePath -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($found -ne $wanted) {
            Stop-Install "the checksum of $archive is $found and should be $wanted. Nothing was installed"
        }

        $unpackDir = Join-Path $work 'unpack'
        try {
            Expand-Archive -Path $archivePath -DestinationPath $unpackDir -Force
        }
        catch {
            Stop-Install "cannot unpack $archive"
        }

        $unpackedBin = Join-Path $unpackDir 'autobus.exe'
        if (-not (Test-Path -Path $unpackedBin -PathType Leaf)) {
            Stop-Install "cannot unpack $archive"
        }

        try {
            New-Item -ItemType Directory -Force -Path $dir | Out-Null
        }
        catch {
            Stop-Install "cannot create $dir"
        }

        $staged = Join-Path $dir ".autobus.new.$PID.exe"
        try {
            Copy-Item -Path $unpackedBin -Destination $staged -Force
        }
        catch {
            Stop-Install "cannot write to $dir"
        }

        $exitCode = -1
        $stdout = ''
        try {
            $psi = New-Object System.Diagnostics.ProcessStartInfo
            $psi.FileName = $staged
            $psi.Arguments = '--version'
            $psi.UseShellExecute = $false
            $psi.CreateNoWindow = $true
            $psi.RedirectStandardOutput = $true
            $psi.RedirectStandardError = $true
            $proc = [System.Diagnostics.Process]::Start($psi)
            $errTask = $proc.StandardError.ReadToEndAsync()
            $stdout = $proc.StandardOutput.ReadToEnd()
            $null = $errTask.GetAwaiter().GetResult()
            $proc.WaitForExit()
            $exitCode = $proc.ExitCode
        }
        catch {
            Stop-Install 'the program does not run on this machine. Nothing was installed'
        }
        $lines = @($stdout -split "`r?`n" | Where-Object { $_ })
        if ($exitCode -ne 0 -or $lines.Count -eq 0) {
            Stop-Install 'the program does not run on this machine. Nothing was installed'
        }
        $is = [string]$lines[0]

        $dest = Join-Path $dir 'autobus.exe'
        try {
            Move-Item -Path $staged -Destination $dest -Force
            $staged = $null
        }
        catch {
            Stop-Install "cannot write to $dir (if autobus.exe is running, stop it and try again)"
        }

        Write-Say "installed $is as $dest"

        $normDir = $dir.TrimEnd('\', '/').ToLowerInvariant()
        $inPath = $false
        if ($env:PATH) {
            foreach ($entry in ($env:PATH -split ';')) {
                if ($entry -and $entry.TrimEnd('\', '/').ToLowerInvariant() -eq $normDir) {
                    $inPath = $true
                    break
                }
            }
        }
        if (-not $inPath) {
            Write-Say "$dir is not in PATH. Add it for your user with: `$p = [Environment]::GetEnvironmentVariable('Path', 'User'); [Environment]::SetEnvironmentVariable('Path', (`"`$p;$dir`").TrimStart(';'), 'User')"
        }
    }
    finally {
        if ($staged -and (Test-Path $staged)) {
            Remove-Item -Force $staged -ErrorAction SilentlyContinue
        }
        if (Test-Path $work) {
            Remove-Item -Recurse -Force $work -ErrorAction SilentlyContinue
        }
    }
}

# At the very end, so that nothing runs if the download of this file breaks off.
Install-Autobus
