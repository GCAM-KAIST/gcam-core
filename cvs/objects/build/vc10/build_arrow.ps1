# Builds the static Arrow C++ and Parquet libraries that the Parquet output of GCAM needs
# (parquetdb-location in the configuration), and installs them in <gcam-core>\libs\arrow, where
# objects.vcxproj looks for them (libs\arrow\include; parquet_static.lib, arrow_static.lib and
# arrow_bundled_dependencies.lib in libs\arrow\lib). Then build objects.sln as usual.
#
# Windows counterpart of ..\linux\build_arrow.sh (same Arrow version). Minimal build: Parquet with
# ZSTD only, static libraries, Release, x64, dynamic C runtime (/MD) as objects.vcxproj builds.
# Boost comes from GCAM's own libs\boost-lib (stage folder, as objects.vcxproj uses); Arrow
# downloads its other bundled dependencies itself. Needs Visual Studio 2022 or later with the C++
# workload (its cmake is used when cmake is not on PATH). Run it from any folder:
#   powershell -ExecutionPolicy Bypass -File build_arrow.ps1 [-Jobs 4]
# Optional: -Prefix <install folder>, -Src <download and build folder> (default libs\arrow-build).
param(
    [int]$Jobs = 4,
    [string]$Prefix = "",
    [string]$Src = ""
)
$ErrorActionPreference = "Stop"

$Version = "26.0.1"
$Sha512 = "2ee7efc6ae5b1a2d2c4f2daa52110d16d2e64c02f27f341b462459341528bdcdc796c043c4834baa80dbcb4bac0219d1c705741485973e9207656124f83e74dd"
$Url = "https://archive.apache.org/dist/arrow/arrow-$Version/apache-arrow-$Version.tar.gz"

$Root = (Resolve-Path (Join-Path $PSScriptRoot "..\..\..\..")).Path
if ($Prefix -eq "") { $Prefix = Join-Path $Root "libs\arrow" }
if ($Src -eq "") { $Src = Join-Path $Root "libs\arrow-build" }
$Tarball = Join-Path $Src "apache-arrow-$Version.tar.gz"

$cmake = Get-Command cmake -ErrorAction SilentlyContinue
if ($cmake) { $cmake = $cmake.Source } else {
    $vswhere = Join-Path ${env:ProgramFiles(x86)} "Microsoft Visual Studio\Installer\vswhere.exe"
    $vs = & $vswhere -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
    $cmake = Join-Path $vs "Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin\cmake.exe"
    if (-not (Test-Path $cmake)) { throw "cmake not found on PATH or in Visual Studio" }
}

New-Item -ItemType Directory -Force -Path $Src | Out-Null
if (-not (Test-Path $Tarball)) {
    Invoke-WebRequest -Uri $Url -OutFile "$Tarball.part" -UseBasicParsing
    Move-Item "$Tarball.part" $Tarball
}
$hash = (Get-FileHash -Algorithm SHA512 $Tarball).Hash.ToLower()
if ($hash -ne $Sha512) { throw "SHA-512 of $Tarball does not match" }
$SrcDir = Join-Path $Src "apache-arrow-$Version"
if (-not (Test-Path $SrcDir)) { tar -xzf $Tarball -C $Src; if ($LASTEXITCODE) { throw "tar failed" } }

$Build = Join-Path $Src "build"
& $cmake -S (Join-Path $SrcDir "cpp") -B $Build -G "Visual Studio 17 2022" -A x64 `
    "-DCMAKE_INSTALL_PREFIX=$Prefix" `
    -DARROW_BUILD_STATIC=ON -DARROW_BUILD_SHARED=OFF -DARROW_USE_STATIC_CRT=OFF `
    -DARROW_PARQUET=ON -DARROW_IPC=ON -DARROW_WITH_ZSTD=ON `
    -DARROW_WITH_SNAPPY=OFF -DARROW_WITH_LZ4=OFF -DARROW_WITH_ZLIB=OFF -DARROW_WITH_BROTLI=OFF -DARROW_WITH_BZ2=OFF `
    -DARROW_COMPUTE=OFF -DARROW_CSV=OFF -DARROW_JSON=OFF -DARROW_DATASET=OFF -DARROW_FILESYSTEM=OFF `
    -DARROW_JEMALLOC=OFF -DARROW_MIMALLOC=OFF -DARROW_WITH_UTF8PROC=OFF -DARROW_WITH_RE2=OFF `
    -DARROW_BUILD_TESTS=OFF -DARROW_BUILD_BENCHMARKS=OFF -DARROW_BUILD_EXAMPLES=OFF `
    -DARROW_BUILD_UTILITIES=OFF -DARROW_BUILD_INTEGRATION=OFF -DARROW_TESTING=OFF `
    -DPARQUET_BUILD_EXECUTABLES=OFF -DPARQUET_BUILD_EXAMPLES=OFF -DPARQUET_REQUIRE_ENCRYPTION=OFF `
    -DARROW_DEPENDENCY_SOURCE=BUNDLED -DBoost_SOURCE=SYSTEM `
    "-DBoost_ROOT=$Root\libs\boost-lib\stage"
if ($LASTEXITCODE) { throw "cmake configure failed" }
& $cmake --build $Build --config Release -j $Jobs
if ($LASTEXITCODE) { throw "cmake build failed" }
& $cmake --install $Build --config Release
if ($LASTEXITCODE) { throw "cmake install failed" }

foreach ($lib in "parquet_static.lib", "arrow_static.lib", "arrow_bundled_dependencies.lib") {
    if (-not (Test-Path (Join-Path $Prefix "lib\$lib"))) { throw "Missing $lib in $Prefix\lib" }
}
Write-Host "Arrow $Version installed in $Prefix. Build objects.sln (Release, x64) as usual."
Write-Host "The download and build folder $Src may be removed."
