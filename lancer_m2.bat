@echo off
cd /d "%~dp0"
echo [1/4] Demarrage de Kafka et du flux de transactions...
docker compose --profile flux up -d --build
if errorlevel 1 goto erreur
timeout /t 30 /nobreak >nul
echo [2/4] Pipeline batch M2 (quelques minutes au premier lancement)...
docker compose --profile m2 run --rm --build pipeline
if errorlevel 1 goto erreur
echo [3/4] Chemin temps reel pendant 2 minutes...
docker compose --profile m2 up -d speed
if errorlevel 1 goto erreur
timeout /t 120 /nobreak >nul
docker compose --profile m2 logs --tail 25 speed
echo [4/4] Reconciliation batch / temps reel et rapports...
docker compose --profile m2 stop speed
docker compose --profile m2 run --rm pipeline sh -c "python pipeline_medallion.py && python -m pipeline.report"
if errorlevel 1 goto erreur
echo TERMINE AVEC SUCCES
goto fin
:erreur
echo ECHEC : voir les messages ci-dessus.
:fin
docker compose --profile flux --profile m2 stop
pause
