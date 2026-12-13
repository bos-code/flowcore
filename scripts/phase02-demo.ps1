[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"

# Reproducible Phase 02 local operator demo for Windows PowerShell (5.1 and 7+):
# 1. Starts an isolated PostgreSQL 18.7 Compose instance (never touches developer volumes).
# 2. Starts flowcore before migrations -> /health/live=200, /health/ready=503 (schema_missing).
# 3. Applies migrations -> /health/ready transitions to 200 {"status":"ready"}.
# 4. Stops PostgreSQL -> /health/live=200, /health/ready=503 (database_unavailable).
# 5. Restarts PostgreSQL -> /health/ready recovers to 200 {"status":"ready"}.
# 6. Sends interrupt signal for clean shutdown and tears down only the demo resources.

foreach ($tool in @("go", "docker", "psql")) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
        throw "Required tool '$tool' not found on PATH."
    }
}

& docker compose version | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw "docker compose plugin is required."
}

$composeProject = if ($env:FLOWCORE_DEMO_PROJECT) { $env:FLOWCORE_DEMO_PROJECT } else { "flowcore-demo-$PID" }
$dbPort = if ($env:FLOWCORE_DB_PORT) { $env:FLOWCORE_DB_PORT } else { "55433" }
$listenAddr = if ($env:FLOWCORE_LISTEN_ADDR) { $env:FLOWCORE_LISTEN_ADDR } else { "127.0.0.1:18080" }

if ([string]::IsNullOrEmpty($env:FLOWCORE_DB_PASSWORD)) {
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    $bytes = New-Object byte[] 16
    $rng.GetBytes($bytes)
    $rng.Dispose()
    $dbPassword = ([System.BitConverter]::ToString($bytes) -replace '-', '').ToLowerInvariant()
} else {
    $dbPassword = $env:FLOWCORE_DB_PASSWORD
}

$envVarsToRestore = @{}
$managedVars = @(
    "COMPOSE_PROJECT_NAME",
    "FLOWCORE_DB_PASSWORD",
    "FLOWCORE_DB_PORT",
    "FLOWCORE_LISTEN_ADDR",
    "FLOWCORE_DATABASE_URL",
    "FLOWCORE_DB_MAX_CONNS",
    "FLOWCORE_DB_MIN_CONNS",
    "FLOWCORE_DB_CONNECT_TIMEOUT",
    "FLOWCORE_DB_QUERY_TIMEOUT",
    "FLOWCORE_DB_HEALTH_TIMEOUT",
    "FLOWCORE_DB_MAX_CONN_LIFETIME",
    "FLOWCORE_DB_MAX_CONN_IDLE_TIME",
    "FLOWCORE_DB_HEALTH_CHECK_PERIOD",
    "PGHOST",
    "PGPORT",
    "PGUSER",
    "PGDATABASE",
    "PGPASSWORD",
    "PGCONNECT_TIMEOUT"
)
foreach ($name in $managedVars) {
    $envVarsToRestore[$name] = [Environment]::GetEnvironmentVariable($name, "Process")
}

$env:COMPOSE_PROJECT_NAME = $composeProject
$env:FLOWCORE_DB_PASSWORD = $dbPassword
$env:FLOWCORE_DB_PORT = $dbPort
$env:FLOWCORE_LISTEN_ADDR = $listenAddr
$env:FLOWCORE_DATABASE_URL = "postgres://flowcore:${dbPassword}@127.0.0.1:${dbPort}/flowcore?sslmode=disable"
if (-not $env:FLOWCORE_DB_MAX_CONNS) { $env:FLOWCORE_DB_MAX_CONNS = "10" }
if (-not $env:FLOWCORE_DB_MIN_CONNS) { $env:FLOWCORE_DB_MIN_CONNS = "0" }
if (-not $env:FLOWCORE_DB_CONNECT_TIMEOUT) { $env:FLOWCORE_DB_CONNECT_TIMEOUT = "2s" }
if (-not $env:FLOWCORE_DB_QUERY_TIMEOUT) { $env:FLOWCORE_DB_QUERY_TIMEOUT = "5s" }
if (-not $env:FLOWCORE_DB_HEALTH_TIMEOUT) { $env:FLOWCORE_DB_HEALTH_TIMEOUT = "2s" }
if (-not $env:FLOWCORE_DB_MAX_CONN_LIFETIME) { $env:FLOWCORE_DB_MAX_CONN_LIFETIME = "30m" }
if (-not $env:FLOWCORE_DB_MAX_CONN_IDLE_TIME) { $env:FLOWCORE_DB_MAX_CONN_IDLE_TIME = "5m" }
if (-not $env:FLOWCORE_DB_HEALTH_CHECK_PERIOD) { $env:FLOWCORE_DB_HEALTH_CHECK_PERIOD = "5s" }
$env:PGHOST = "127.0.0.1"
$env:PGPORT = $dbPort
$env:PGUSER = "flowcore"
$env:PGDATABASE = "flowcore"
$env:PGPASSWORD = $dbPassword
$env:PGCONNECT_TIMEOUT = "5"

if (-not ("FlowCoreDemoProcess" -as [type])) {
    Add-Type -TypeDefinition @"
using System;
using System.ComponentModel;
using System.Runtime.InteropServices;

public static class FlowCoreDemoProcess {
    [StructLayout(LayoutKind.Sequential)]
    public struct SECURITY_ATTRIBUTES {
        public int nLength;
        public IntPtr lpSecurityDescriptor;
        public bool bInheritHandle;
    }

    [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Unicode)]
    public struct STARTUPINFO {
        public int cb;
        public string lpReserved;
        public string lpDesktop;
        public string lpTitle;
        public int dwX;
        public int dwY;
        public int dwXSize;
        public int dwYSize;
        public int dwXCountChars;
        public int dwYCountChars;
        public int dwFillAttribute;
        public int dwFlags;
        public short wShowWindow;
        public short cbReserved2;
        public IntPtr lpReserved2;
        public IntPtr hStdInput;
        public IntPtr hStdOutput;
        public IntPtr hStdError;
    }

    [StructLayout(LayoutKind.Sequential)]
    public struct PROCESS_INFORMATION {
        public IntPtr hProcess;
        public IntPtr hThread;
        public int dwProcessId;
        public int dwThreadId;
    }

    public sealed class HandleInfo {
        public int Pid;
        public IntPtr ProcessHandle;
    }

    private const uint GENERIC_WRITE = 0x40000000;
    private const uint FILE_SHARE_READ = 0x00000001;
    private const uint FILE_SHARE_WRITE = 0x00000002;
    private const uint CREATE_ALWAYS = 2;
    private const uint FILE_ATTRIBUTE_NORMAL = 0x00000080;
    private const uint CREATE_NEW_PROCESS_GROUP = 0x00000200;
    private const int STARTF_USESTDHANDLES = 0x00000100;
    private const uint WAIT_OBJECT_0 = 0x00000000;

    [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
    private static extern IntPtr CreateFile(
        string lpFileName,
        uint dwDesiredAccess,
        uint dwShareMode,
        ref SECURITY_ATTRIBUTES lpSecurityAttributes,
        uint dwCreationDisposition,
        uint dwFlagsAndAttributes,
        IntPtr hTemplateFile);

    [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
    private static extern bool CreateProcess(
        string lpApplicationName,
        string lpCommandLine,
        IntPtr lpProcessAttributes,
        IntPtr lpThreadAttributes,
        bool bInheritHandles,
        uint dwCreationFlags,
        IntPtr lpEnvironment,
        string lpCurrentDirectory,
        ref STARTUPINFO lpStartupInfo,
        out PROCESS_INFORMATION lpProcessInformation);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GenerateConsoleCtrlEvent(uint dwCtrlEvent, uint dwProcessGroupId);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern uint WaitForSingleObject(IntPtr hHandle, uint dwMilliseconds);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetExitCodeProcess(IntPtr hProcess, out uint lpExitCode);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool CloseHandle(IntPtr hObject);

    public static HandleInfo Start(string exePath, string logPath) {
        var sa = new SECURITY_ATTRIBUTES();
        sa.nLength = Marshal.SizeOf(sa);
        sa.bInheritHandle = true;

        IntPtr logHandle = CreateFile(
            logPath,
            GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            ref sa,
            CREATE_ALWAYS,
            FILE_ATTRIBUTE_NORMAL,
            IntPtr.Zero);

        if (logHandle == new IntPtr(-1)) {
            throw new Win32Exception(Marshal.GetLastWin32Error());
        }

        try {
            var si = new STARTUPINFO();
            si.cb = Marshal.SizeOf(si);
            si.dwFlags = STARTF_USESTDHANDLES;
            si.hStdOutput = logHandle;
            si.hStdError = logHandle;
            si.hStdInput = IntPtr.Zero;

            PROCESS_INFORMATION pi;
            if (!CreateProcess(
                exePath,
                null,
                IntPtr.Zero,
                IntPtr.Zero,
                true,
                CREATE_NEW_PROCESS_GROUP,
                IntPtr.Zero,
                null,
                ref si,
                out pi)) {
                throw new Win32Exception(Marshal.GetLastWin32Error());
            }

            CloseHandle(pi.hThread);
            var info = new HandleInfo();
            info.Pid = pi.dwProcessId;
            info.ProcessHandle = pi.hProcess;
            return info;
        } finally {
            CloseHandle(logHandle);
        }
    }

    public static bool IsAlive(HandleInfo info) {
        return WaitForSingleObject(info.ProcessHandle, 0) != WAIT_OBJECT_0;
    }

    public static int StopGracefully(HandleInfo info, uint timeoutMs) {
        GenerateConsoleCtrlEvent(1, (uint)info.Pid);
        uint waited = WaitForSingleObject(info.ProcessHandle, timeoutMs);
        if (waited != WAIT_OBJECT_0) {
            return -1;
        }
        uint exitCode;
        if (!GetExitCodeProcess(info.ProcessHandle, out exitCode)) {
            throw new Win32Exception(Marshal.GetLastWin32Error());
        }
        return (int)exitCode;
    }

    public static void Close(HandleInfo info) {
        if (info != null && info.ProcessHandle != IntPtr.Zero) {
            CloseHandle(info.ProcessHandle);
            info.ProcessHandle = IntPtr.Zero;
        }
    }
}
"@
}

function Wait-PgIsReady {
    param([int]$Attempts = 45)
    for ($i = 0; $i -lt $Attempts; $i++) {
        & docker compose exec -T postgres pg_isready -h 127.0.0.1 -U flowcore -d flowcore 2>$null | Out-Null
        if ($LASTEXITCODE -eq 0) {
            return
        }
        Start-Sleep -Seconds 1
    }
    throw "PostgreSQL did not become ready via pg_isready."
}

function Invoke-HealthGet {
    param([string]$Url)
    $req = [System.Net.HttpWebRequest]::Create($Url)
    $req.Method = "GET"
    $req.Timeout = 5000
    try {
        $resp = [System.Net.HttpWebResponse]$req.GetResponse()
    } catch [System.Net.WebException] {
        if ($null -eq $_.Exception.Response) {
            return @{ StatusCode = 0; Body = "" }
        }
        $resp = [System.Net.HttpWebResponse]$_.Exception.Response
    }
    try {
        $code = [int]$resp.StatusCode
        $reader = New-Object System.IO.StreamReader($resp.GetResponseStream())
        $body = $reader.ReadToEnd().Trim()
        $reader.Dispose()
        return @{ StatusCode = $code; Body = $body }
    } finally {
        $resp.Dispose()
    }
}

function Wait-Health {
    param(
        [string]$Path,
        [int]$ExpectedCode,
        [string]$ExpectedStatus,
        [string]$ExpectedReason = "",
        [int]$TimeoutSeconds,
        $ServerInfo,
        [string]$LogPath
    )
    $url = "http://${listenAddr}${Path}"
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    $lastCode = 0
    $lastBody = ""
    $statusPattern = '"status"\s*:\s*"' + [regex]::Escape($ExpectedStatus) + '"'
    $reasonPattern = '"reason"\s*:\s*"' + [regex]::Escape($ExpectedReason) + '"'

    while ((Get-Date) -lt $deadline) {
        if ($null -ne $ServerInfo -and -not [FlowCoreDemoProcess]::IsAlive($ServerInfo)) {
            if (Test-Path $LogPath) { Get-Content $LogPath | Write-Host }
            throw "flowcore exited unexpectedly while polling $Path."
        }
        $res = Invoke-HealthGet -Url $url
        $lastCode = $res.StatusCode
        $lastBody = $res.Body
        if ($lastCode -eq $ExpectedCode -and ($lastBody -match $statusPattern) -and ([string]::IsNullOrEmpty($ExpectedReason) -or ($lastBody -match $reasonPattern))) {
            Write-Host "  $Path -> HTTP $lastCode $lastBody"
            return
        }
        Start-Sleep -Milliseconds 500
    }

    if (Test-Path $LogPath) { Get-Content $LogPath | Write-Host }
    throw "Timed out waiting for $Path == HTTP $ExpectedCode ($ExpectedStatus/$ExpectedReason); last was HTTP $lastCode $lastBody"
}

$workDir = Join-Path ([System.IO.Path]::GetTempPath()) "flowcore-demo-$PID-$(Get-Random)"
New-Item -ItemType Directory -Path $workDir | Out-Null
$flowcoreExe = Join-Path $workDir "flowcore.exe"
$migrateExe = Join-Path $workDir "migrate.exe"
$logFile = Join-Path $workDir "flowcore.log"
$serverInfo = $null
$torndown = $false

try {
    Write-Host "Demo Compose project: $composeProject"
    Write-Host "Demo database URL: postgres://flowcore:***@127.0.0.1:${dbPort}/flowcore?sslmode=disable"
    Write-Host "Demo listen address: $listenAddr"

    Write-Host "[1/7] Building cmd/flowcore and cmd/migrate..."
    & go build -o $flowcoreExe ./cmd/flowcore
    if ($LASTEXITCODE -ne 0) { throw "go build ./cmd/flowcore failed." }
    & go build -o $migrateExe ./cmd/migrate
    if ($LASTEXITCODE -ne 0) { throw "go build ./cmd/migrate failed." }

    Write-Host "[2/7] Starting isolated PostgreSQL and waiting for pg_isready..."
    & docker compose up -d --wait --wait-timeout 90 postgres
    if ($LASTEXITCODE -ne 0) { throw "docker compose up failed." }
    Wait-PgIsReady

    Write-Host "[3/7] Starting flowcore BEFORE migrations..."
    $serverInfo = [FlowCoreDemoProcess]::Start($flowcoreExe, $logFile)
    Wait-Health -Path "/health/live" -ExpectedCode 200 -ExpectedStatus "alive" -TimeoutSeconds 15 -ServerInfo $serverInfo -LogPath $logFile
    Wait-Health -Path "/health/ready" -ExpectedCode 503 -ExpectedStatus "not_ready" -ExpectedReason "schema_missing" -TimeoutSeconds 15 -ServerInfo $serverInfo -LogPath $logFile

    Write-Host "[4/7] Running cmd/migrate and verifying automatic readiness transition..."
    & $migrateExe
    if ($LASTEXITCODE -ne 0) { throw "cmd/migrate failed." }
    Wait-Health -Path "/health/ready" -ExpectedCode 200 -ExpectedStatus "ready" -TimeoutSeconds 15 -ServerInfo $serverInfo -LogPath $logFile

    Write-Host "[5/7] Stopping PostgreSQL to simulate database outage..."
    & docker compose stop postgres
    if ($LASTEXITCODE -ne 0) { throw "docker compose stop postgres failed." }
    Wait-Health -Path "/health/ready" -ExpectedCode 503 -ExpectedStatus "not_ready" -ExpectedReason "database_unavailable" -TimeoutSeconds 20 -ServerInfo $serverInfo -LogPath $logFile
    Wait-Health -Path "/health/live" -ExpectedCode 200 -ExpectedStatus "alive" -TimeoutSeconds 10 -ServerInfo $serverInfo -LogPath $logFile

    Write-Host "[6/7] Restarting PostgreSQL and verifying automatic readiness recovery..."
    & docker compose start postgres
    if ($LASTEXITCODE -ne 0) { throw "docker compose start postgres failed." }
    Wait-PgIsReady
    Wait-Health -Path "/health/ready" -ExpectedCode 200 -ExpectedStatus "ready" -TimeoutSeconds 25 -ServerInfo $serverInfo -LogPath $logFile

    Write-Host "[7/7] Sending interrupt signal for clean shutdown and tearing down demo resources..."
    $exitCode = [FlowCoreDemoProcess]::StopGracefully($serverInfo, 10000)
    if ($exitCode -ne 0) {
        if (Test-Path $logFile) { Get-Content $logFile | Write-Host }
        throw "flowcore did not exit cleanly on interrupt (exit code: $exitCode)."
    }
    [FlowCoreDemoProcess]::Close($serverInfo)
    $serverInfo = $null

    & docker compose down -v
    if ($LASTEXITCODE -ne 0) { throw "docker compose down -v failed." }
    $torndown = $true
    Write-Host "PASS: Phase 02 demo completed cleanly with no leaked processes or volumes."
} finally {
    if ($null -ne $serverInfo) {
        if ([FlowCoreDemoProcess]::IsAlive($serverInfo)) {
            $ec = [FlowCoreDemoProcess]::StopGracefully($serverInfo, 5000)
            if ($ec -eq -1) {
                Stop-Process -Id $serverInfo.Pid -Force -ErrorAction SilentlyContinue
            }
        }
        [FlowCoreDemoProcess]::Close($serverInfo)
    }
    if (-not $torndown) {
        & docker compose down -v 2>$null | Out-Null
    }
    Remove-Item -Recurse -Force -ErrorAction SilentlyContinue $workDir
    foreach ($name in $managedVars) {
        [Environment]::SetEnvironmentVariable($name, $envVarsToRestore[$name], "Process")
    }
}
