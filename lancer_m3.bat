@echo off
cd /d "%~dp0"
if not exist .env py -3.11 scripts\preparer_env.py
if not exist .env (echo ECHEC : creer le fichier .env, voir .env.example & goto fin)
echo [1/3] Construction des images, une par une (long au premier lancement)...
for %%S in (producer speed mlflow airflow-init superset-init) do (
  call :construire %%S
  if errorlevel 1 goto erreur
)
echo [2/3] Demarrage de la plateforme complete...
docker compose --profile full up -d --build
if errorlevel 1 goto erreur
echo [3/3] Verification de bout en bout...
docker compose --profile full --profile verif run --rm --build verification
if errorlevel 1 goto erreur
echo TERMINE AVEC SUCCES
echo Ports par defaut : Airflow 8080, MLflow 5000, Superset 8088, Grafana 3000
echo (ports changes : voir les lignes _PORT du fichier .env)
echo Identifiants : admin ou analyste, mots de passe dans le fichier .env
goto fin

:construire
rem 4 essais : les telechargements deja faits sont conserves d'un essai a l'autre.
for /l %%N in (1,1,4) do (
  docker compose --profile full build %1 && exit /b 0
  echo Nouvel essai pour %1 ...
)
exit /b 1

:erreur
echo ECHEC : voir les messages ci-dessus.
:fin
pause
