@echo off
setlocal
cd /d "%~dp0"
title Prep2Predict
set "PY=python"
if exist "venv\Scripts\python.exe" set "PY=venv\Scripts\python.exe"
if exist ".venv\Scripts\python.exe" set "PY=.venv\Scripts\python.exe"
"%PY%" -c "import sys;sys.exit(sys.version_info < (3,11))" >nul 2>&1
if errorlevel 1 (
    echo Install a compatible 64-bit Python version. Python 3.14 is the tested version.
    goto failed
)
"%PY%" -c "import fastapi, uvicorn, pandas, numpy, openpyxl, duckdb, pyarrow, python_multipart" >nul 2>&1
if not errorlevel 1 goto launch
if not "%PY%"=="python" goto install
echo Creating a local Python environment...
python -m venv .venv
if errorlevel 1 goto failed
set "PY=.venv\Scripts\python.exe"
:install
echo Installing the project requirements into the local environment...
"%PY%" -m pip install -r requirements.txt
if errorlevel 1 goto failed
:launch
echo Starting Prep2Predict. Leave this window open during use.
"%PY%" -B launcher.py
if errorlevel 1 goto failed
exit /b 0
:failed
echo Prep2Predict could not start. Check the message above.
pause
exit /b 1
