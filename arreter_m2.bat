@echo off
cd /d "%~dp0"
docker compose --profile flux --profile m2 down --remove-orphans
echo Tout est arrete.
timeout /t 5 >nul
