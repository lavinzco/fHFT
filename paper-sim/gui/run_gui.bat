@echo off
cd /d "%~dp0.."
if not exist target\release\paper_bulk.exe (
  call "C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Auxiliary\Build\vcvars64.bat" >nul
  cargo build --release
)
start "" pythonw gui\paper_gui.py
