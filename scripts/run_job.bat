
@echo off
setlocal
cd /d %~dp0..
python -m etl_pipeline.cli run
endlocal
