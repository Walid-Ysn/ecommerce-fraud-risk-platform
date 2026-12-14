@echo off
cd /d "%~dp0"
if not exist logs mkdir logs
set LOG=logs\verification_ingestion.log
echo Verification de l'ingestion (la premiere fois : quelques minutes)...
docker compose --profile flux up -d --build > %LOG% 2>&1
echo CODE_UP=%errorlevel% >> %LOG%
echo Attente de 60 secondes...
timeout /t 60 /nobreak >nul
docker compose --profile flux ps -a >> %LOG% 2>&1
echo --- CONNECTEUR >> %LOG%
curl.exe -s http://localhost:8083/connectors/transactions-file-source/status >> %LOG% 2>&1
echo. >> %LOG%
echo --- TOPIC >> %LOG%
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic transactions >> %LOG% 2>&1
echo --- MESSAGES >> %LOG%
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic transactions --from-beginning --max-messages 3 --timeout-ms 30000 >> %LOG% 2>&1
type %LOG%
echo.
echo FIN DE LA VERIFICATION >> %LOG%
echo Pour arreter : docker compose --profile flux down
pause
