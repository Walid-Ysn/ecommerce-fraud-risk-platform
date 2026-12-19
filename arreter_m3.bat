@echo off
cd /d "%~dp0"
docker compose --profile full --profile verif --profile m2 --profile flux down --remove-orphans
echo Tout est arrete (les donnees restent dans les volumes Docker).
timeout /t 5 >nul
