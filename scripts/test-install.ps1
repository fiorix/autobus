# Checks install.ps1 against releases served locally: a first install, an
# update, one release by its number, another folder with spaces, and everything
# that has to leave what is there as it is.
#
#   scripts/test-install.ps1 <archive>
#
# The archive is what scripts/package-windows.ps1 makes for this machine.
param(
    [Parameter(Mandatory = $true)]
    [string]$Archive
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$Root = Split-Path -Parent $PSScriptRoot
$Archive = (Resolve-Path $Archive).Path
$Name = Split-Path -Leaf $Archive
$InstallScript = Join-Path $Root 'install.ps1'

$Dir = Join-Path ([System.IO.Path]::GetTempPath()) ("autobus-test-install-" + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Force -Path $Dir | Out-Null

$Www = Join-Path $Dir 'www'
New-Item -ItemType Directory -Force -Path $Www | Out-Null

function Set-Release {
    param(
        [string]$Version,
        [string]$ZipPath
    )
    $relDir = Join-Path $Www "download\$Version"
    New-Item -ItemType Directory -Force -Path $relDir | Out-Null
    $dest = Join-Path $relDir $Name
    Copy-Item -Path $ZipPath -Destination $dest -Force
    $hash = (Get-FileHash -Path $dest -Algorithm SHA256).Hash.ToLowerInvariant()
    Set-Content -Path (Join-Path $relDir 'SHA256SUMS') -Value "$hash  $Name" -Encoding Ascii
}

function Set-Latest {
    param([string]$Version)
    $latestDir = Join-Path $Www 'latest\download'
    if (Test-Path $latestDir) {
        Remove-Item -Recurse -Force $latestDir
    }
    New-Item -ItemType Directory -Force -Path $latestDir | Out-Null
    Copy-Item -Path (Join-Path $Www "download\$Version\*") -Destination $latestDir -Force
}

$FirstDir = Join-Path $Dir 'first'
$SecondDir = Join-Path $Dir 'second'
Expand-Archive -Path $Archive -DestinationPath $FirstDir -Force
New-Item -ItemType Directory -Force -Path $SecondDir | Out-Null
Copy-Item -Path (Join-Path $FirstDir 'autobus.exe') -Destination (Join-Path $SecondDir 'autobus.exe')
Copy-Item -Path (Join-Path $FirstDir 'LICENSE') -Destination (Join-Path $SecondDir 'LICENSE')
# Append bytes to the PE overlay so the two binaries differ while still running.
[System.IO.File]::AppendAllText((Join-Path $SecondDir 'autobus.exe'), 'another')
$SecondZip = Join-Path $Dir 'second.zip'
Compress-Archive -Path (Join-Path $SecondDir 'autobus.exe'), (Join-Path $SecondDir 'LICENSE') -DestinationPath $SecondZip

Set-Release 'v1.0.0' $Archive
Set-Release 'v1.1.0' $SecondZip
Set-Latest 'v1.0.0'

# Lightweight in-process TCP HTTP file server on a background runspace so it
# needs no HTTP.sys privileges or external tools.
$ServerState = [hashtable]::Synchronized(@{
    Root = $Www
    Stop = $false
})
$Listener = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, 0)
$Listener.Start()
$Port = $Listener.LocalEndpoint.Port

$ServerPs = [powershell]::Create()
$null = $ServerPs.AddScript({
    param($Listener, $State)
    while (-not $State.Stop) {
        try {
            $client = $Listener.AcceptTcpClient()
        }
        catch {
            break
        }
        try {
            $stream = $client.GetStream()
            $reader = New-Object System.IO.StreamReader($stream, [System.Text.Encoding]::ASCII, $false, 1024, $true)
            $reqLine = $reader.ReadLine()
            while ($true) {
                $hdr = $reader.ReadLine()
                if ([string]::IsNullOrEmpty($hdr)) { break }
            }
            $status = '404 Not Found'
            $body = [byte[]]@()
            if ($reqLine -and $reqLine -match '^GET\s+([^\s?]+)') {
                $rel = [System.Uri]::UnescapeDataString($Matches[1]).TrimStart('/').Replace('/', '\')
                $file = Join-Path $State.Root $rel
                if (Test-Path -Path $file -PathType Leaf) {
                    $body = [System.IO.File]::ReadAllBytes($file)
                    $status = '200 OK'
                }
            }
            $header = "HTTP/1.1 $status`r`nContent-Length: $($body.Length)`r`nConnection: close`r`n`r`n"
            $headerBytes = [System.Text.Encoding]::ASCII.GetBytes($header)
            $stream.Write($headerBytes, 0, $headerBytes.Length)
            if ($body.Length -gt 0) {
                $stream.Write($body, 0, $body.Length)
            }
            $stream.Flush()
        }
        catch {
        }
        finally {
            try { $client.Close() } catch {}
        }
    }
}).AddArgument($Listener).AddArgument($ServerState)
$ServerHandle = $ServerPs.BeginInvoke()

$LocalAppData = Join-Path $Dir 'localappdata'
New-Item -ItemType Directory -Force -Path $LocalAppData | Out-Null
$Program = Join-Path $LocalAppData 'autobus\bin\autobus.exe'
$OutFile = Join-Path $Dir 'out.txt'

function Fail-Test {
    param([string]$Message)
    [Console]::Error.WriteLine("test-install: FAILED: $Message")
    if (Test-Path $OutFile) {
        Get-Content $OutFile | ForEach-Object { [Console]::Error.WriteLine("    $_") }
    }
    throw $Message
}

function Invoke-InstallWith {
    param([hashtable]$EnvOverrides = @{})

    $saved = @{}
    $keys = @('AUTOBUS_VERSION', 'AUTOBUS_INSTALL_DIR', 'AUTOBUS_RELEASES_URL', 'AUTOBUS_ARCH', 'LOCALAPPDATA', 'PATH')
    foreach ($k in $keys) {
        $saved[$k] = [Environment]::GetEnvironmentVariable($k, 'Process')
    }
    try {
        [Environment]::SetEnvironmentVariable('AUTOBUS_VERSION', $null, 'Process')
        [Environment]::SetEnvironmentVariable('AUTOBUS_INSTALL_DIR', $null, 'Process')
        [Environment]::SetEnvironmentVariable('AUTOBUS_ARCH', $null, 'Process')
        [Environment]::SetEnvironmentVariable('LOCALAPPDATA', $LocalAppData, 'Process')
        [Environment]::SetEnvironmentVariable('AUTOBUS_RELEASES_URL', "http://127.0.0.1:$Port", 'Process')
        foreach ($entry in $EnvOverrides.GetEnumerator()) {
            [Environment]::SetEnvironmentVariable($entry.Key, $entry.Value, 'Process')
        }
        $shell = (Get-Process -Id $PID).Path
        $psi = New-Object System.Diagnostics.ProcessStartInfo
        $psi.FileName = $shell
        $psi.Arguments = "-NoProfile -ExecutionPolicy Bypass -File `"$InstallScript`""
        $psi.UseShellExecute = $false
        $psi.RedirectStandardOutput = $true
        $psi.RedirectStandardError = $true
        $proc = [System.Diagnostics.Process]::Start($psi)
        $stderrTask = $proc.StandardError.ReadToEndAsync()
        $stdout = $proc.StandardOutput.ReadToEnd()
        $stderr = $stderrTask.GetAwaiter().GetResult()
        $proc.WaitForExit()
        Set-Content -Path $OutFile -Value ($stdout + $stderr) -Encoding UTF8
        return $proc.ExitCode
    }
    finally {
        foreach ($k in $keys) {
            [Environment]::SetEnvironmentVariable($k, $saved[$k], 'Process')
        }
    }
}

function Assert-Eq {
    param($Actual, $Expected, [string]$Label)
    if ($Actual -ne $Expected) {
        Fail-Test "${Label}: expected '$Expected', got '$Actual'"
    }
}

function Assert-Says {
    param([string]$Needle)
    $text = Get-Content -Path $OutFile -Raw
    if ($text -notlike "*$Needle*") {
        Fail-Test "it does not say '$Needle'"
    }
}

function Assert-SameFile {
    param([string]$Expected, [string]$Actual, [string]$Label)
    $h1 = (Get-FileHash -Path $Expected -Algorithm SHA256).Hash
    $h2 = (Get-FileHash -Path $Actual -Algorithm SHA256).Hash
    if ($h1 -ne $h2) {
        Fail-Test $Label
    }
}

function Assert-Installed {
    param([string]$ExpectedBin, [string]$Label)
    Assert-SameFile $ExpectedBin $Program $Label
    $count = @(Get-ChildItem -Path (Split-Path -Parent $Program) -File).Count
    Assert-Eq $count 1 'files in the folder'
}

try {
    Write-Host '== a first install'
    Assert-Eq (Invoke-InstallWith) 0 'the first install'
    Assert-Installed (Join-Path $FirstDir 'autobus.exe') 'not the program of the newest release'
    Assert-Says 'is not in PATH'

    $binDir = Split-Path -Parent $Program
    Assert-Eq (Invoke-InstallWith @{ PATH = "$binDir;$env:PATH" }) 0 'a second one with the folder in PATH'
    if ((Get-Content -Path $OutFile -Raw) -like '*is not in PATH*') {
        Fail-Test 'it misses the folder that is in PATH'
    }

    Write-Host '== an update'
    Set-Latest 'v1.1.0'
    Assert-Eq (Invoke-InstallWith) 0 'the update'
    Assert-Installed (Join-Path $SecondDir 'autobus.exe') 'not the program of the update'

    Write-Host '== one release by its number and another folder'
    Assert-Eq (Invoke-InstallWith @{ AUTOBUS_VERSION = 'v1.0.0' }) 0 'an older release'
    Assert-Installed (Join-Path $FirstDir 'autobus.exe') 'not the program of the older release'
    $otherDir = Join-Path $Dir 'my programs'
    Assert-Eq (Invoke-InstallWith @{ AUTOBUS_INSTALL_DIR = $otherDir }) 0 'another folder'
    Assert-SameFile (Join-Path $SecondDir 'autobus.exe') (Join-Path $otherDir 'autobus.exe') 'nothing in the other folder'

    Write-Host '== whatever is wrong leaves the old program'
    Assert-Eq (Invoke-InstallWith @{ AUTOBUS_VERSION = 'v9.9.9' }) 1 'a release that is not there'
    Assert-Says 'cannot download'

    Copy-Item -Path $SecondZip -Destination (Join-Path $Www "download\v1.0.0\$Name") -Force
    Assert-Eq (Invoke-InstallWith @{ AUTOBUS_VERSION = 'v1.0.0' }) 1 'a wrong checksum'
    Assert-Says 'Nothing was installed'

    Set-Content -Path (Join-Path $Www 'download\v1.0.0\SHA256SUMS') -Value '' -Encoding Ascii
    Assert-Eq (Invoke-InstallWith @{ AUTOBUS_VERSION = 'v1.0.0' }) 1 'no checksum'
    Assert-Says 'has no checksum'

    $brokenDir = Join-Path $Dir 'broken'
    New-Item -ItemType Directory -Force -Path $brokenDir | Out-Null
    Set-Content -Path (Join-Path $brokenDir 'autobus.exe') -Value 'not a valid pe executable' -Encoding Ascii
    $brokenZip = Join-Path $Dir 'broken.zip'
    Compress-Archive -Path (Join-Path $brokenDir 'autobus.exe') -DestinationPath $brokenZip
    Set-Release 'v1.2.0' $brokenZip
    Assert-Eq (Invoke-InstallWith @{ AUTOBUS_VERSION = 'v1.2.0' }) 1 'a program that does not run'
    Assert-Says 'does not run'
    Assert-Installed (Join-Path $FirstDir 'autobus.exe') 'the old program is gone'

    Write-Host '== an unsupported processor'
    Assert-Eq (Invoke-InstallWith @{ AUTOBUS_ARCH = 'riscv64' }) 1 'unsupported arch'
    Assert-Says 'there is no program for'
    Assert-Installed (Join-Path $FirstDir 'autobus.exe') 'the old program is gone'

    Write-Host 'test-install: ok'
}
finally {
    $ServerState.Stop = $true
    try { $Listener.Stop() } catch {}
    try { $ServerPs.EndInvoke($ServerHandle) } catch {}
    $ServerPs.Dispose()
    Remove-Item -Recurse -Force $Dir -ErrorAction SilentlyContinue
}
