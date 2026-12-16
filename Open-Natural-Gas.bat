@echo off
cd /d "%~dp0"
where py >nul 2>nul
if errorlevel 1 (
  echo Python 3 is required. Install Python 3, then double-click this file again.
  pause
  exit /b 1
)
start "" cmd /c "timeout /t 2 /nobreak >nul & start http://127.0.0.1:8502"
if exist ".venv\Scripts\python.exe" (
  ".venv\Scripts\python.exe" app.py --port 8502
) else (
  py -3 app.py --port 8502
)
pause
