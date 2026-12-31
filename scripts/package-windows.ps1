# Builds the Windows CLI binary as it is released, for the architecture of this
# machine (or -Target), and packs it: target/dist/autobus-windows-<arch>.zip
# holds autobus.exe, LICENSE and NOTICE. Debug symbols (.pdb), when produced, go into
# an archive of their own beside it.
param(
    [string]$Target
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$Root = Split-Path -Parent $PSScriptRoot
Push-Location $Root
try {
    if (-not $Target) {
        $archEnv = $env:PROCESSOR_ARCHITECTURE
        switch ($archEnv) {
            'AMD64' { $Target = 'x86_64-pc-windows-msvc' }
            'ARM64' { $Target = 'aarch64-pc-windows-msvc' }
            default { throw "unsupported Windows processor architecture: $archEnv" }
        }
    }

    switch ($Target) {
        'x86_64-pc-windows-msvc' { $Arch = 'x86_64' }
        'aarch64-pc-windows-msvc' { $Arch = 'aarch64' }
        default { throw "unsupported Windows target: $Target" }
    }

    $Name = "autobus-windows-$Arch"
    $Dist = Join-Path $Root 'target\dist'
    $Work = Join-Path $Dist $Name

    & cargo build --release --locked -p autobus --target $Target
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }

    if (Test-Path $Work) {
        Remove-Item -Recurse -Force $Work
    }
    New-Item -ItemType Directory -Force -Path $Work | Out-Null

    $ReleaseDir = Join-Path $Root "target\$Target\release"
    $Bin = Join-Path $ReleaseDir 'autobus.exe'
    $Pdb = Join-Path $ReleaseDir 'autobus.pdb'

    Copy-Item -Path $Bin -Destination (Join-Path $Work 'autobus.exe')
    Copy-Item -Path (Join-Path $Root 'LICENSE') -Destination (Join-Path $Work 'LICENSE')
    Copy-Item -Path (Join-Path $Root 'NOTICE') -Destination (Join-Path $Work 'NOTICE')

    $Zip = Join-Path $Dist "$Name.zip"
    if (Test-Path $Zip) {
        Remove-Item -Force $Zip
    }
    Compress-Archive -Path (Join-Path $Work 'autobus.exe'), (Join-Path $Work 'LICENSE'), (Join-Path $Work 'NOTICE') -DestinationPath $Zip

    $DebugZip = Join-Path $Dist "$Name-debug.zip"
    if (Test-Path $DebugZip) {
        Remove-Item -Force $DebugZip
    }
    if (Test-Path $Pdb) {
        Compress-Archive -Path $Pdb -DestinationPath $DebugZip
    }

    & (Join-Path $Work 'autobus.exe') --version
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }

    Get-ChildItem -Path $Dist -Filter '*.zip' | Format-Table Name, Length -AutoSize
}
finally {
    Pop-Location
}
