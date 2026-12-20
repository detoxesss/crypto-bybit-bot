@echo off
chcp 65001 >nul
cd /d "%~dp0"
where python >nul 2>&1
if errorlevel 1 (
  echo Python не найден. Скачай его с python.org и при установке отметь галочку "Add python.exe to PATH".
  pause
  exit /b
)
if not exist .venv (
  echo Первый запуск: ставлю нужные библиотеки, это минута...
  python -m venv .venv
)
call .venv\Scripts\activate.bat
python -m pip install -q --disable-pip-version-check -r requirements.txt
python bot.py
pause
