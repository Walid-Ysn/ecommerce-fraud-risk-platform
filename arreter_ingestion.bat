@echo off
cd /d "%~dp0"
docker compose --profile flux down > logs\arret.log 2>&1
echo Ingestion arretee.
pause
