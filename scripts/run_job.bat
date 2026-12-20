@echo off
setlocal
cd /d %~dp0..
if exist ".venv\Scripts\python.exe" (
    ".venv\Scripts\python.exe" -m etl_pipeline.cli run
) else (
    python -m etl_pipeline.cli run
)
endlocal
