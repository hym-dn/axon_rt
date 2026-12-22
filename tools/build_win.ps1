<#
.SYNOPSIS
    AxonRT Windows 一键编译与测试脚本（Conan 2 + CMake + CTest）。

.DESCRIPTION
    在 Windows (MSVC) 环境下自动完成：
    1. 洁净室标识符合规扫描（可选跳过）；
    2. Conan 2 依赖安装与工具链生成（首次构建或指定 -InstallDeps 时触发）；
    3. CMake 配置与并行编译；
    4. CTest 单元测试执行（可选跳过）。

.EXAMPLE
    .\tools\build_win.ps1
    默认执行 Release 增量编译、洁净室扫描与单元测试。

.EXAMPLE
    .\tools\build_win.ps1 -Config Debug -Clean -InstallDeps
    清理 build 目录，重新拉取 Debug 依赖并完整构建与测试。

.EXAMPLE
    .\tools\build_win.ps1 -SkipTests -SkipCleanroom
    仅快速编译 Release 目标，跳过扫描与单测。
#>

[CmdletBinding()]
param(
    [ValidateSet("Release", "Debug", "RelWithDebInfo", "MinSizeRel")]
    [string]$Config = "Release",

    [string[]]$RedlineTarget = @(),
    [switch]$Clean,
    [switch]$InstallDeps,
    [switch]$SkipTests,
    [switch]$SkipCleanroom,
    [switch]$SkipRedlines
)

$ErrorActionPreference = "Stop"

$RepoRoot = Split-Path -Parent $PSScriptRoot
$BuildDir = Join-Path $RepoRoot "build"
$ToolchainFile = Join-Path $BuildDir "generators\conan_toolchain.cmake"
$CleanroomScript = Join-Path $RepoRoot ".agents\skills\verifying-axon-quality\scripts\check_cleanroom.py"
$RedlineScript = Join-Path $RepoRoot ".agents\skills\verifying-axon-quality\scripts\check_coding_redlines.py"

function Invoke-Step {
    param(
        [string]$Title,
        [scriptblock]$Action
    )
    Write-Host ""
    Write-Host "=== [AxonRT] $Title ===" -ForegroundColor Cyan
    & $Action
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[ERROR] 步骤失败（退出码 $LASTEXITCODE）: $Title" -ForegroundColor Red
        exit $LASTEXITCODE
    }
}

Push-Location $RepoRoot
try {
    if ($Clean -and (Test-Path $BuildDir)) {
        Write-Host "=== [AxonRT] 清理构建目录: $BuildDir ===" -ForegroundColor Yellow
        Remove-Item -Path $BuildDir -Recurse -Force
    }

    if (-not $SkipCleanroom) {
        if ((Get-Command python -ErrorAction SilentlyContinue) -and (Test-Path $CleanroomScript)) {
            Invoke-Step "洁净室合规扫描" {
                python $CleanroomScript $RepoRoot
            }
        } else {
            Write-Host "[WARN] 未检测到 python 或扫描脚本，已跳过洁净室扫描。" -ForegroundColor Yellow
        }
    }

    if (-not $SkipRedlines -and $RedlineTarget.Count -gt 0) {
        if ((Get-Command python -ErrorAction SilentlyContinue) -and (Test-Path $RedlineScript)) {
            Invoke-Step "车载编码红线机械门禁 ($($RedlineTarget -join ', '))" {
                python $RedlineScript @RedlineTarget
            }
        } else {
            Write-Host "[WARN] 未检测到 python 或红线扫描脚本，已跳过红线扫描。" -ForegroundColor Yellow
        }
    }

    if ($InstallDeps -or -not (Test-Path $ToolchainFile)) {
        if (-not (Get-Command conan -ErrorAction SilentlyContinue)) {
            Write-Host "[ERROR] 未找到 conan 命令，请先安装 Conan 2 并确保其在 PATH 中。" -ForegroundColor Red
            exit 1
        }
        Invoke-Step "Conan 2 安装依赖与生成工具链 ($Config)" {
            conan install . --build=missing -s "build_type=$Config" -s compiler.cppstd=17
        }
    }

    Invoke-Step "CMake 配置 ($Config)" {
        if (Test-Path (Join-Path $BuildDir "generators\CMakePresets.json")) {
            cmake --preset conan-default
        } else {
            cmake -S $RepoRoot -B $BuildDir
        }
    }

    Invoke-Step "CMake 并行编译 ($Config)" {
        cmake --build $BuildDir --config $Config --parallel
    }

    if (-not $SkipTests) {
        Invoke-Step "运行 CTest 单元测试 ($Config)" {
            ctest --test-dir $BuildDir -C $Config --output-on-failure
        }
    }

    Write-Host ""
    Write-Host "[OK] AxonRT ($Config) Windows 构建流程全部完成。" -ForegroundColor Green
    Write-Host "     产物目录: $(Join-Path $BuildDir "bin\$Config")" -ForegroundColor Green
}
finally {
    Pop-Location
}
