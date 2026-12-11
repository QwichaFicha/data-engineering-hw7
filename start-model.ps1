param([string]$LogDirectory = "evidence")

# Downloads are pinned. Runtime binaries and model weights stay outside Git.
$ErrorActionPreference='Stop'
$repoRoot=Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location -LiteralPath $repoRoot
try {
  $health=Invoke-RestMethod -Uri 'http://127.0.0.1:8088/health' -TimeoutSec 2
  if ($health.status -eq 'ok') { Write-Output 'Model backend is already running.'; exit 0 }
} catch {}
New-Item -ItemType Directory -Force -Path models,run,evidence | Out-Null
$logDirectoryPath=Join-Path $repoRoot $LogDirectory
New-Item -ItemType Directory -Force -Path $logDirectoryPath | Out-Null
$model=Join-Path $repoRoot 'models\qwen2.5-1.5b-instruct-q4_k_m.gguf'
if (-not (Test-Path -LiteralPath $model)) {
  curl.exe --fail --location --retry 3 --output $model 'https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct-GGUF/resolve/91cad51170dc346986eccefdc2dd33a9da36ead9/qwen2.5-1.5b-instruct-q4_k_m.gguf'
  if ($LASTEXITCODE -ne 0) { throw 'Model download failed' }
}
if ((Get-FileHash -LiteralPath $model -Algorithm SHA256).Hash.ToLowerInvariant() -ne '6a1a2eb6d15622bf3c96857206351ba97e1af16c30d7a74ee38970e434e9407e') { throw 'Model checksum mismatch' }
$engine=Join-Path $repoRoot 'run\llama-vulkan\llama-server.exe'
if (-not (Test-Path -LiteralPath $engine)) {
  $archive=Join-Path $repoRoot 'run\llama-vulkan.zip'
  curl.exe --fail --location --retry 3 --output $archive 'https://github.com/ggml-org/llama.cpp/releases/download/b12977/llama-b12977-bin-win-vulkan-x64.zip'
  if ($LASTEXITCODE -ne 0) { throw 'Engine download failed' }
  if ((Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant() -ne '7eb25d19b6279242eadcd6bca45a1ffb2660b7de7fe074014ae6e2dc739c511f') { throw 'Engine checksum mismatch' }
  Expand-Archive -LiteralPath $archive -DestinationPath (Join-Path $repoRoot 'run\llama-vulkan') -Force
}
$env:VK_LOADER_LAYERS_DISABLE='~implicit~'
$arguments=@('-m','models/qwen2.5-1.5b-instruct-q4_k_m.gguf','--host','127.0.0.1','--port','8088','--ctx-size','8192','--parallel','1','--threads','4','--threads-batch','6','--n-gpu-layers','999','--alias','Qwen2.5-1.5B-Instruct-Q4_K_M','--no-webui')
$process=Start-Process -FilePath $engine -ArgumentList $arguments -WorkingDirectory $repoRoot -WindowStyle Hidden -RedirectStandardOutput (Join-Path $logDirectoryPath '05-model-backend.stdout.log') -RedirectStandardError (Join-Path $logDirectoryPath '05-model-backend.stderr.log') -PassThru
[IO.File]::WriteAllText((Join-Path $repoRoot 'run\model-pid.txt'),[string]$process.Id)
Write-Output ('Started model backend PID '+$process.Id)
$modelReadyDeadline=[DateTime]::UtcNow.AddSeconds(60)
while ([DateTime]::UtcNow -lt $modelReadyDeadline) {
  $process.Refresh()
  if ($process.HasExited) { throw 'Model backend exited before becoming ready. Check its logs.' }
  try {
    $health=Invoke-RestMethod -Uri 'http://127.0.0.1:8088/health' -TimeoutSec 2
    if ($health.status -eq 'ok') {
      Write-Output 'Model backend is ready at http://127.0.0.1:8088'
      return
    }
  } catch {}
  Start-Sleep -Seconds 1
}
throw 'Model backend did not become ready in 60 seconds. Check its logs.'
