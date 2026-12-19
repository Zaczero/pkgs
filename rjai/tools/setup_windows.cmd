@echo off
setlocal EnableExtensions DisableDelayedExpansion
rem Attach external LLVM to this unpacked installation only.
set "bin=%~dp0bin"
set "search=%PATH:"=%"
set "errorlevel="
set "choice=%JAI_LIBLLVM%"
call :select LLVM-C.dll JAI_LIBLLVM || exit /b 1
set "choice=%JAI_LLD%"
call :select lld-link.exe JAI_LLD || exit /b 1
set "choice=%JAI_LLVM_AR%"
call :select llvm-ar.exe JAI_LLVM_AR || exit /b 1

for %%F in (Gnu link wasm darwin) do (
    "%JAI_LLD%" -flavor %%F --version >nul
    if errorlevel 1 goto bad_linker
    if not errorlevel 0 goto bad_linker
)
"%JAI_LLD%" -flavor invalid --version >nul 2>&1
if not "%errorlevel%"=="1" goto bad_linker
"%JAI_LLVM_AR%" --version >nul
if not "%errorlevel%"=="0" (
    echo Cannot run "%JAI_LLVM_AR%". 1>&2
    exit /b 1
)
set "source=%JAI_LLD%"
call :install lld.exe || exit /b 1
set "source=%JAI_LLVM_AR%"
call :install llvm-ar.exe || exit /b 1
exit /b 0

:bad_linker
echo Expected a multicall linker: "%JAI_LLD%". 1>&2
exit /b 1

:select
rem Resolve without parsing command output in the console code page. Skip
rem our own copies on PATH, including after the installation has moved.
set "name=%1"
if defined choice (
    for %%I in ("%choice%") do if not "%%~nxI"=="%choice%" (
        if exist "%choice%" goto found
        goto missing
    )
    if /i "%1"=="LLVM-C.dll" (
        if exist "%choice%" goto found
        goto missing
    )
    for %%I in ("%choice%") do if "%%~xI"=="" set "choice=%choice%.exe"
)
if defined choice set "name=%choice%"
for %%D in ("%search:;=";"%") do if not "%%~D"=="" (
    for %%I in ("%%~D\%name%") do if /i not "%%~dpI"=="%bin%\" if exist "%%~fI" (
        set "choice=%%~fI"
        goto found
    )
)
:missing
echo Cannot find %1. Put native LLVM on PATH or set %2 to the file path. 1>&2
exit /b 1
:found
if exist "%choice%\" goto missing
for %%I in ("%choice%") do (
    if /i not "%1"=="LLVM-C.dll" if /i not "%%~xI"==".exe" goto missing
    set "%2=%%~fI"
)
exit /b 0

:install
set "dest=%bin%\%1"
if exist "%dest%" (
    "%SystemRoot%\System32\fc.exe" /b "%source%" "%dest%" >nul
    if errorlevel 0 if not errorlevel 1 exit /b 0
    echo "%dest%" differs. Move it aside before switching LLVM. 1>&2
    exit /b 1
)
rem Reserve a private name across concurrent setups. REN never replaces
rem a destination that appeared while we were copying.
set "stage=%dest%.%random%.%random%.tmp"
mkdir "%stage%.lock" || exit /b 1
if exist "%stage%" goto collision
copy /b /-y "%source%" "%stage%" <nul >nul || goto failed
"%SystemRoot%\System32\fc.exe" /b "%source%" "%stage%" >nul || goto failed
ren "%stage%" "%1" || goto failed
rmdir "%stage%.lock" || exit /b 1
exit /b 0
:failed
if exist "%stage%" del "%stage%"
:collision
rmdir "%stage%.lock"
echo Cannot install "%dest%". 1>&2
exit /b 1
