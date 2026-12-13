[CmdletBinding()]
param()

$ErrorActionPreference = "Stop"

# Reproducible Phase 03 local operator demo for Windows PowerShell (5.1 and 7+):
# Executes all 22 verification steps covering durable 1,000-task job submission,
# cursor pagination, idempotent replay (identical & reordered keys), 409 conflict
# rejection, 10-way concurrent duplicate submission, flowcore restart recovery,
# PostgreSQL outage/recovery, and clean CTRL_BREAK_EVENT shutdown with 0 leaked
# pg_stat_activity sessions.

foreach ($tool in @("go", "docker")) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
        throw "Required tool '$tool' not found on PATH."
    }
}

& docker compose version | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw "docker compose plugin is required."
}

$composeProject = if ($env:FLOWCORE_DEMO_PROJECT) { $env:FLOWCORE_DEMO_PROJECT } else { "flowcore-p3-demo-$PID" }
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
    "FLOWCORE_MAX_REQUEST_BODY_BYTES",
    "FLOWCORE_MAX_TASKS_PER_JOB",
    "FLOWCORE_MAX_TASK_PAYLOAD_BYTES",
    "FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES",
    "FLOWCORE_MAX_TASK_TYPE_BYTES",
    "FLOWCORE_DEFAULT_PAGE_LIMIT",
    "FLOWCORE_MAX_PAGE_LIMIT",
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
if (-not $env:FLOWCORE_MAX_REQUEST_BODY_BYTES) { $env:FLOWCORE_MAX_REQUEST_BODY_BYTES = "16777216" }
if (-not $env:FLOWCORE_MAX_TASKS_PER_JOB) { $env:FLOWCORE_MAX_TASKS_PER_JOB = "5000" }
if (-not $env:FLOWCORE_MAX_TASK_PAYLOAD_BYTES) { $env:FLOWCORE_MAX_TASK_PAYLOAD_BYTES = "65536" }
if (-not $env:FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES) { $env:FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES = "256" }
if (-not $env:FLOWCORE_MAX_TASK_TYPE_BYTES) { $env:FLOWCORE_MAX_TASK_TYPE_BYTES = "128" }
if (-not $env:FLOWCORE_DEFAULT_PAGE_LIMIT) { $env:FLOWCORE_DEFAULT_PAGE_LIMIT = "100" }
if (-not $env:FLOWCORE_MAX_PAGE_LIMIT) { $env:FLOWCORE_MAX_PAGE_LIMIT = "200" }
$env:PGHOST = "127.0.0.1"
$env:PGPORT = $dbPort
$env:PGUSER = "flowcore"
$env:PGDATABASE = "flowcore"
$env:PGPASSWORD = $dbPassword
$env:PGCONNECT_TIMEOUT = "5"

if (-not ("FlowCorePhase03Process" -as [type])) {
    Add-Type -TypeDefinition @"
using System;
using System.ComponentModel;
using System.Runtime.InteropServices;

public static class FlowCorePhase03Process {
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

function Invoke-PsqlScalar {
    param([string]$Sql)
    $out = & docker compose exec -T postgres psql -X -At -v ON_ERROR_STOP=1 -U flowcore -d flowcore -c $Sql
    if ($LASTEXITCODE -ne 0) {
        throw "psql query failed (exit $LASTEXITCODE): $Sql"
    }
    return (($out -join "`n").Trim())
}

function Invoke-HttpJson {
    param(
        [string]$Method,
        [string]$Url,
        [string]$JsonBody = ""
    )
    $req = [System.Net.HttpWebRequest]::Create($Url)
    $req.Method = $Method
    $req.Timeout = 30000
    if ($Method -eq "POST") {
        $payloadBytes = [System.Text.Encoding]::UTF8.GetBytes($JsonBody)
        $req.ContentType = "application/json"
        $req.ContentLength = $payloadBytes.Length
        $reqStream = $req.GetRequestStream()
        try {
            $reqStream.Write($payloadBytes, 0, $payloadBytes.Length)
        } finally {
            $reqStream.Dispose()
        }
    }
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
        if ($null -ne $ServerInfo -and -not [FlowCorePhase03Process]::IsAlive($ServerInfo)) {
            if (Test-Path $LogPath) { Get-Content $LogPath | Write-Host }
            throw "flowcore exited unexpectedly while polling $Path."
        }
        $res = Invoke-HttpJson -Method "GET" -Url $url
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

function Assert-Equal {
    param($Actual, $Expected, [string]$Label)
    if ($null -eq $Actual -or ([string]$Actual -ne [string]$Expected)) {
        throw "${Label}: expected '$Expected', got '$Actual'."
    }
}

function Assert-IntEqual {
    param($Actual, [long]$Expected, [string]$Label)
    if ($null -eq $Actual -or $Actual -is [bool]) {
        throw "${Label}: expected integer '$Expected', got '$Actual'."
    }
    $parsed = 0L
    if (-not [long]::TryParse([string]$Actual, [ref]$parsed) -or $parsed -ne $Expected) {
        throw "${Label}: expected integer '$Expected', got '$Actual'."
    }
}

function Assert-ZeroNumber {
    param($Actual, [string]$Label)
    if ($null -eq $Actual -or $Actual -is [bool]) {
        throw "${Label}: expected numeric 0, got '$Actual'."
    }
    $parsed = 0.0
    if (-not [double]::TryParse([string]$Actual, [System.Globalization.NumberStyles]::Float, [System.Globalization.CultureInfo]::InvariantCulture, [ref]$parsed) -or $parsed -ne 0.0) {
        throw "${Label}: expected numeric 0, got '$Actual'."
    }
}

function Assert-BoolEqual {
    param($Actual, [bool]$Expected, [string]$Label)
    if ($null -eq $Actual -or -not ($Actual -is [bool]) -or $Actual -ne $Expected) {
        throw "${Label}: expected boolean '$Expected', got '$Actual'."
    }
}

function Assert-Uuid {
    param($Value, [string]$Label)
    $s = [string]$Value
    if ($s -notmatch '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$') {
        throw "${Label}: expected UUID, got '$s'."
    }
}

function New-TasksPayload {
    param(
        [string]$IdempotencyKey,
        [int]$Count,
        [bool]$Reordered = $false,
        [int]$SeqOffset = 0
    )
    $sb = New-Object System.Text.StringBuilder ($Count * 64 + 128)
    if ($Reordered) {
        [void]$sb.Append('{"tasks":[')
    } else {
        [void]$sb.Append('{"idempotency_key":"')
        [void]$sb.Append($IdempotencyKey)
        [void]$sb.Append('","tasks":[')
    }
    for ($i = 0; $i -lt $Count; $i++) {
        if ($i -gt 0) { [void]$sb.Append(',') }
        $seq = $i + $SeqOffset
        if ($Reordered) {
            [void]$sb.Append('{"max_attempts":3,"payload":{"seq":')
            [void]$sb.Append($seq)
            [void]$sb.Append('},"type":"synthetic"}')
        } else {
            [void]$sb.Append('{"type":"synthetic","payload":{"seq":')
            [void]$sb.Append($seq)
            [void]$sb.Append('},"max_attempts":3}')
        }
    }
    if ($Reordered) {
        [void]$sb.Append('],"idempotency_key":"')
        [void]$sb.Append($IdempotencyKey)
        [void]$sb.Append('"}')
    } else {
        [void]$sb.Append(']}')
    }
    return $sb.ToString()
}

function Assert-JobSummary {
    param([string]$JobId)
    $res = Invoke-HttpJson -Method "GET" -Url "http://${listenAddr}/v1/jobs/${JobId}"
    Assert-IntEqual $res.StatusCode 200 "GET /v1/jobs/${JobId} HTTP status"
    $summary = $res.Body | ConvertFrom-Json
    Assert-Equal $summary.job_id $JobId "GET /v1/jobs/{id} job_id"
    Assert-Equal $summary.status "queued" "GET /v1/jobs/{id} status"
    Assert-IntEqual $summary.total_tasks 1000 "GET /v1/jobs/{id} total_tasks"
    Assert-IntEqual $summary.queued_tasks 1000 "GET /v1/jobs/{id} queued_tasks"
    Assert-IntEqual $summary.running_tasks 0 "GET /v1/jobs/{id} running_tasks"
    Assert-IntEqual $summary.retry_wait_tasks 0 "GET /v1/jobs/{id} retry_wait_tasks"
    Assert-IntEqual $summary.succeeded_tasks 0 "GET /v1/jobs/{id} succeeded_tasks"
    Assert-IntEqual $summary.failed_tasks 0 "GET /v1/jobs/{id} failed_tasks"
    Assert-ZeroNumber $summary.progress_percent "GET /v1/jobs/{id} progress_percent"
}

function Stop-FlowCoreClean {
    param($ServerInfo, [string]$LogPath)
    $exitCode = [FlowCorePhase03Process]::StopGracefully($ServerInfo, 10000)
    if ($exitCode -ne 0) {
        if (Test-Path $LogPath) { Get-Content $LogPath | Write-Host }
        throw "flowcore did not exit cleanly on CTRL_BREAK_EVENT (exit code: $exitCode)."
    }
    [FlowCorePhase03Process]::Close($ServerInfo)
}

$workDir = Join-Path ([System.IO.Path]::GetTempPath()) "flowcore-p3-demo-$PID-$(Get-Random)"
New-Item -ItemType Directory -Path $workDir | Out-Null
$flowcoreExe = Join-Path $workDir "flowcore.exe"
$migrateExe = Join-Path $workDir "migrate.exe"
$logFile1 = Join-Path $workDir "flowcore_run1.log"
$logFile2 = Join-Path $workDir "flowcore_run2.log"
$activeLog = $logFile1
$serverInfo = $null
$torndown = $false

$idemKey1 = "phase03-demo-1000-${composeProject}"
$idemKey2 = "phase03-demo-concurrent-${composeProject}"

try {
    Write-Host "Demo Compose project: $composeProject"
    Write-Host "Demo database URL: postgres://flowcore:***@127.0.0.1:${dbPort}/flowcore?sslmode=disable"
    Write-Host "Demo listen address: $listenAddr"

    Write-Host "[1/22] Building cmd/flowcore and cmd/migrate and starting isolated PostgreSQL 18.7..."
    & go build -o $flowcoreExe ./cmd/flowcore
    if ($LASTEXITCODE -ne 0) { throw "go build ./cmd/flowcore failed." }
    & go build -o $migrateExe ./cmd/migrate
    if ($LASTEXITCODE -ne 0) { throw "go build ./cmd/migrate failed." }
    & docker compose up -d --wait --wait-timeout 90 postgres
    if ($LASTEXITCODE -ne 0) { throw "docker compose up failed." }
    Wait-PgIsReady

    Write-Host "[2/22] Running cmd/migrate to apply database migrations..."
    & $migrateExe
    if ($LASTEXITCODE -ne 0) { throw "cmd/migrate failed." }

    Write-Host "[3/22] Starting flowcore on $listenAddr..."
    $activeLog = $logFile1
    $serverInfo = [FlowCorePhase03Process]::Start($flowcoreExe, $logFile1)

    Write-Host "[4/22] Verifying /health/live=200 and /health/ready=200..."
    Wait-Health -Path "/health/live" -ExpectedCode 200 -ExpectedStatus "alive" -TimeoutSeconds 15 -ServerInfo $serverInfo -LogPath $logFile1
    Wait-Health -Path "/health/ready" -ExpectedCode 200 -ExpectedStatus "ready" -TimeoutSeconds 15 -ServerInfo $serverInfo -LogPath $logFile1

    Write-Host "[5/22] Generating 1,000-task payload and submitting POST /v1/jobs..."
    $payload1 = New-TasksPayload -IdempotencyKey $idemKey1 -Count 1000
    $createRes = Invoke-HttpJson -Method "POST" -Url "http://${listenAddr}/v1/jobs" -JsonBody $payload1
    Assert-IntEqual $createRes.StatusCode 201 "POST /v1/jobs initial create HTTP status"
    $createObj = $createRes.Body | ConvertFrom-Json
    $jobId = [string]$createObj.job_id
    Assert-Uuid $jobId "POST /v1/jobs initial job_id"
    Assert-Equal $createObj.idempotency_key $idemKey1 "POST /v1/jobs idempotency_key"
    Assert-Equal $createObj.status "queued" "POST /v1/jobs status"
    Assert-IntEqual $createObj.task_count 1000 "POST /v1/jobs task_count"
    Assert-BoolEqual $createObj.deduplicated $false "POST /v1/jobs deduplicated"
    Write-Host "  Created job_id=$jobId (HTTP 201, task_count=1000)"

    Write-Host "[6/22] Confirming 1 job row and 1,000 queued task rows in PostgreSQL..."
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.jobs WHERE id = '${jobId}'::uuid AND idempotency_key = '${idemKey1}'") "1" "DB job count"
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${jobId}'::uuid AND status = 'queued'") "1000" "DB queued task count"

    Write-Host "[7/22] Verifying GET /v1/jobs/{id} summary counts and unknown UUID 404..."
    Assert-JobSummary -JobId $jobId
    $unknownRes = Invoke-HttpJson -Method "GET" -Url "http://${listenAddr}/v1/jobs/ffffffff-ffff-ffff-ffff-ffffffffffff"
    Assert-IntEqual $unknownRes.StatusCode 404 "GET /v1/jobs/unknown-uuid HTTP status"

    Write-Host "[8/22] Iterating GET /v1/jobs/{id}/tasks?limit=200 via cursor pagination..."
    $allTaskIds = New-Object 'System.Collections.Generic.HashSet[string]'
    $totalReturned = 0
    $pages = 0
    $cursor = ""
    while ($true) {
        $pageUrl = if ([string]::IsNullOrEmpty($cursor)) {
            "http://${listenAddr}/v1/jobs/${jobId}/tasks?limit=200"
        } else {
            "http://${listenAddr}/v1/jobs/${jobId}/tasks?limit=200&cursor=${cursor}"
        }
        $pageRes = Invoke-HttpJson -Method "GET" -Url $pageUrl
        Assert-IntEqual $pageRes.StatusCode 200 "GET /v1/jobs/{id}/tasks page $($pages + 1) HTTP status"
        $pageObj = $pageRes.Body | ConvertFrom-Json
        Assert-Equal $pageObj.job_id $jobId "GET /v1/jobs/{id}/tasks page $($pages + 1) job_id"
        $tasks = @($pageObj.tasks)
        Assert-IntEqual $tasks.Count 200 "GET /v1/jobs/{id}/tasks page $($pages + 1) task count"
        foreach ($task in $tasks) {
            $tid = if ($null -ne $task.task_id -and -not [string]::IsNullOrEmpty([string]$task.task_id)) {
                [string]$task.task_id
            } elseif ($null -ne $task.id -and -not [string]::IsNullOrEmpty([string]$task.id)) {
                [string]$task.id
            } else {
                throw "Task item in page $($pages + 1) missing task_id/id."
            }
            Assert-Uuid $tid "Paginated task ID"
            [void]$allTaskIds.Add($tid)
            $totalReturned++
        }
        $pages++

        if ($null -eq $pageObj.has_more -or -not ($pageObj.has_more -is [bool])) {
            throw "Page $pages missing boolean has_more."
        }
        if (-not $pageObj.has_more) {
            break
        }
        $cursor = [string]$pageObj.next_cursor
        if ([string]::IsNullOrEmpty($cursor)) {
            throw "Page $pages had has_more=true but empty next_cursor."
        }
        if ($pages -gt 10) {
            throw "Pagination exceeded expected 5 pages."
        }
    }

    Write-Host "[9/22] Asserting 5 pages and 1,000 unique task IDs across cursor pagination..."
    Assert-IntEqual $pages 5 "Pagination page count"
    Assert-IntEqual $totalReturned 1000 "Total paginated task items"
    Assert-IntEqual $allTaskIds.Count 1000 "Unique paginated task IDs"

    Write-Host "[10/22] Repeating identical POST /v1/jobs (idempotent replay)..."
    $replay1Res = Invoke-HttpJson -Method "POST" -Url "http://${listenAddr}/v1/jobs" -JsonBody $payload1
    Assert-IntEqual $replay1Res.StatusCode 200 "Identical replay HTTP status"
    $replay1Obj = $replay1Res.Body | ConvertFrom-Json
    Assert-Equal $replay1Obj.job_id $jobId "Identical replay job_id"
    Assert-BoolEqual $replay1Obj.deduplicated $true "Identical replay deduplicated"
    Assert-IntEqual $replay1Obj.task_count 1000 "Identical replay task_count"

    Write-Host "[11/22] Repeating equivalent POST /v1/jobs with reordered JSON keys..."
    $payload1Reordered = New-TasksPayload -IdempotencyKey $idemKey1 -Count 1000 -Reordered $true
    $replay2Res = Invoke-HttpJson -Method "POST" -Url "http://${listenAddr}/v1/jobs" -JsonBody $payload1Reordered
    Assert-IntEqual $replay2Res.StatusCode 200 "Reordered-key replay HTTP status"
    $replay2Obj = $replay2Res.Body | ConvertFrom-Json
    Assert-Equal $replay2Obj.job_id $jobId "Reordered-key replay job_id"
    Assert-BoolEqual $replay2Obj.deduplicated $true "Reordered-key replay deduplicated"
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = '${idemKey1}'") "1" "DB job count after replays"
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${jobId}'::uuid") "1000" "DB task count after replays"

    Write-Host "[12/22] Submitting conflicting payload on same idempotency_key (expect 409)..."
    $payload1Conflict = New-TasksPayload -IdempotencyKey $idemKey1 -Count 1000 -SeqOffset 10000
    $conflictRes = Invoke-HttpJson -Method "POST" -Url "http://${listenAddr}/v1/jobs" -JsonBody $payload1Conflict
    Assert-IntEqual $conflictRes.StatusCode 409 "Conflicting payload HTTP status"
    $conflictObj = $conflictRes.Body | ConvertFrom-Json
    Assert-Equal $conflictObj.error.code "idempotency_conflict" "Conflicting payload error.code"

    Write-Host "[13/22] Confirming zero extra DB rows after 409 conflict..."
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = '${idemKey1}'") "1" "DB job count after 409"
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${jobId}'::uuid") "1000" "DB task count after 409"

    Write-Host "[14/22] Firing 10 concurrent duplicate POST /v1/jobs requests..."
    $payload2 = New-TasksPayload -IdempotencyKey $idemKey2 -Count 10
    $postUrl = "http://${listenAddr}/v1/jobs"
    $pool = [System.Management.Automation.Runspaces.RunspaceFactory]::CreateRunspacePool(1, 10)
    $pool.Open()
    $startGate = New-Object System.Threading.ManualResetEvent($false)
    $tasksList = @()
    $workerScript = {
        param($TargetUrl, $BodyJson, $Gate)
        $Gate.WaitOne(5000) | Out-Null
        $req = [System.Net.HttpWebRequest]::Create($TargetUrl)
        $req.Method = "POST"
        $req.Timeout = 30000
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($BodyJson)
        $req.ContentType = "application/json"
        $req.ContentLength = $bytes.Length
        $s = $req.GetRequestStream()
        try { $s.Write($bytes, 0, $bytes.Length) } finally { $s.Dispose() }
        try {
            $resp = [System.Net.HttpWebResponse]$req.GetResponse()
        } catch [System.Net.WebException] {
            if ($null -eq $_.Exception.Response) {
                return [PSCustomObject]@{ StatusCode = 0; Body = "" }
            }
            $resp = [System.Net.HttpWebResponse]$_.Exception.Response
        }
        try {
            $code = [int]$resp.StatusCode
            $r = New-Object System.IO.StreamReader($resp.GetResponseStream())
            $body = $r.ReadToEnd().Trim()
            $r.Dispose()
            return [PSCustomObject]@{ StatusCode = $code; Body = $body }
        } finally {
            $resp.Dispose()
        }
    }
    try {
        for ($i = 0; $i -lt 10; $i++) {
            $ps = [PowerShell]::Create()
            $ps.RunspacePool = $pool
            [void]$ps.AddScript($workerScript).AddArgument($postUrl).AddArgument($payload2).AddArgument($startGate)
            $handle = $ps.BeginInvoke()
            $tasksList += [PSCustomObject]@{ PowerShell = $ps; Handle = $handle }
        }
        [void]$startGate.Set()
        $concResults = @()
        foreach ($item in $tasksList) {
            $out = $item.PowerShell.EndInvoke($item.Handle)
            if ($item.PowerShell.HadErrors) {
                $errMsg = ($item.PowerShell.Streams.Error | Out-String)
                throw "Concurrent request worker failed: $errMsg"
            }
            $concResults += $out[0]
            $item.PowerShell.Dispose()
        }
    } finally {
        $startGate.Dispose()
        $pool.Close()
        $pool.Dispose()
    }

    Write-Host "[15/22] Asserting 10 concurrent responses share 1 job_id and DB has 1 job + 10 tasks..."
    $count201 = 0
    $count200 = 0
    $jobId2 = ""
    for ($i = 0; $i -lt $concResults.Count; $i++) {
        $r = $concResults[$i]
        $obj = $r.Body | ConvertFrom-Json
        if ($r.StatusCode -eq 201) {
            $count201++
            Assert-BoolEqual $obj.deduplicated $false "Concurrent request $($i + 1) (201) deduplicated"
        } elseif ($r.StatusCode -eq 200) {
            $count200++
            Assert-BoolEqual $obj.deduplicated $true "Concurrent request $($i + 1) (200) deduplicated"
        } else {
            throw "Concurrent request $($i + 1) returned unexpected HTTP $($r.StatusCode): $($r.Body)"
        }
        $jid = [string]$obj.job_id
        Assert-Uuid $jid "Concurrent request $($i + 1) job_id"
        if ([string]::IsNullOrEmpty($jobId2)) {
            $jobId2 = $jid
        } else {
            Assert-Equal $jid $jobId2 "Concurrent request $($i + 1) job_id consistency"
        }
    }
    Assert-IntEqual $count201 1 "Concurrent HTTP 201 count"
    Assert-IntEqual $count200 9 "Concurrent HTTP 200 count"
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.jobs WHERE id = '${jobId2}'::uuid AND idempotency_key = '${idemKey2}'") "1" "DB concurrent job count"
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${jobId2}'::uuid AND status = 'queued'") "10" "DB concurrent task count"

    Write-Host "[16/22] Gracefully terminating and restarting flowcore..."
    Stop-FlowCoreClean -ServerInfo $serverInfo -LogPath $logFile1
    $serverInfo = $null
    $activeLog = $logFile2
    $serverInfo = [FlowCorePhase03Process]::Start($flowcoreExe, $logFile2)

    Write-Host "[17/22] Verifying /health/ready=200 and GET /v1/jobs/{id} persistence across flowcore restart..."
    Wait-Health -Path "/health/ready" -ExpectedCode 200 -ExpectedStatus "ready" -TimeoutSeconds 15 -ServerInfo $serverInfo -LogPath $logFile2
    Assert-JobSummary -JobId $jobId

    Write-Host "[18/22] Stopping PostgreSQL and verifying /health/ready=503 (database_unavailable)..."
    & docker compose stop postgres
    if ($LASTEXITCODE -ne 0) { throw "docker compose stop postgres failed." }
    Wait-Health -Path "/health/ready" -ExpectedCode 503 -ExpectedStatus "not_ready" -ExpectedReason "database_unavailable" -TimeoutSeconds 20 -ServerInfo $serverInfo -LogPath $logFile2
    Wait-Health -Path "/health/live" -ExpectedCode 200 -ExpectedStatus "alive" -TimeoutSeconds 10 -ServerInfo $serverInfo -LogPath $logFile2

    Write-Host "[19/22] Restarting PostgreSQL and waiting for /health/ready=200 recovery..."
    & docker compose start postgres
    if ($LASTEXITCODE -ne 0) { throw "docker compose start postgres failed." }
    Wait-PgIsReady
    Wait-Health -Path "/health/ready" -ExpectedCode 200 -ExpectedStatus "ready" -TimeoutSeconds 25 -ServerInfo $serverInfo -LogPath $logFile2

    Write-Host "[20/22] Verifying GET /v1/jobs/{id} still returns 1,000 queued tasks after DB outage..."
    Assert-JobSummary -JobId $jobId

    Write-Host "[21/22] Repeating identical POST /v1/jobs after DB recovery (expect 200, zero extra rows)..."
    $recoverReplayRes = Invoke-HttpJson -Method "POST" -Url "http://${listenAddr}/v1/jobs" -JsonBody $payload1
    Assert-IntEqual $recoverReplayRes.StatusCode 200 "Post-outage replay HTTP status"
    $recoverReplayObj = $recoverReplayRes.Body | ConvertFrom-Json
    Assert-Equal $recoverReplayObj.job_id $jobId "Post-outage replay job_id"
    Assert-BoolEqual $recoverReplayObj.deduplicated $true "Post-outage replay deduplicated"
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.jobs") "2" "Total DB jobs after recovery"
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${jobId}'::uuid") "1000" "DB task count for job 1 after recovery"
    Assert-Equal (Invoke-PsqlScalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${jobId2}'::uuid") "10" "DB task count for job 2 after recovery"

    Write-Host "[22/22] Sending interrupt signal for clean shutdown, checking 0 leaked PG sessions, and tearing down..."
    Stop-FlowCoreClean -ServerInfo $serverInfo -LogPath $logFile2
    $serverInfo = $null
    $leftoverConns = ""
    for ($i = 0; $i -lt 15; $i++) {
        $leftoverConns = Invoke-PsqlScalar "SELECT count(*) FROM pg_stat_activity WHERE datname = 'flowcore' AND application_name = 'flowcore'"
        if ($leftoverConns -eq "0") { break }
        Start-Sleep -Milliseconds 200
    }
    Assert-Equal $leftoverConns "0" "pg_stat_activity leftover flowcore connections"

    & docker compose down -v
    if ($LASTEXITCODE -ne 0) { throw "docker compose down -v failed." }
    $torndown = $true
    Write-Host "PASS: Phase 03 22-step demo completed cleanly with no leaked processes, connections, or volumes."
} finally {
    if ($null -ne $serverInfo) {
        if ([FlowCorePhase03Process]::IsAlive($serverInfo)) {
            $ec = [FlowCorePhase03Process]::StopGracefully($serverInfo, 5000)
            if ($ec -eq -1) {
                Stop-Process -Id $serverInfo.Pid -Force -ErrorAction SilentlyContinue
            }
        }
        [FlowCorePhase03Process]::Close($serverInfo)
    }
    if (-not $torndown) {
        & docker compose down -v 2>$null | Out-Null
    }
    Remove-Item -Recurse -Force -ErrorAction SilentlyContinue $workDir
    foreach ($name in $managedVars) {
        [Environment]::SetEnvironmentVariable($name, $envVarsToRestore[$name], "Process")
    }
}
