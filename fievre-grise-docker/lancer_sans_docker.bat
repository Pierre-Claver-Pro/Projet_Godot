@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo === Fievre grise : moteur SANS Docker ===

rem Lit les reglages du fichier .env
for /f "usebackq eol=# tokens=1,* delims==" %%a in (".env") do set "%%a=%%b"

where python >nul 2>&1
if errorlevel 1 (
  echo.
  echo Python est introuvable. Installe-le pour TON compte, sans droits administrateur :
  echo   - Microsoft Store : cherche "Python 3.12" et clique sur Obtenir
  echo   - ou python.org, installeur "Install for me only"
  echo Puis ferme cette fenetre et relance ce fichier.
  pause
  exit /b 1
)

where ollama >nul 2>&1
if errorlevel 1 (
  echo.
  echo Ollama est introuvable. Installe-le pour TON compte ^(sans droits administrateur^) :
  echo   telecharge OllamaSetup.exe sur https://ollama.com/download et lance-le.
  echo Puis ferme cette fenetre et relance ce fichier.
  pause
  exit /b 1
)

echo.
echo [1/4] Installation des bibliotheques Python...
python -m pip install --user -q -r moteur\requirements.txt
if errorlevel 1 (
  echo Echec de pip. Copie le message ci-dessus et envoie-le moi.
  pause
  exit /b 1
)

echo [2/4] Demarrage d'Ollama...
ollama list >nul 2>&1
if errorlevel 1 (
  start "Ollama" /min ollama serve
  timeout /t 6 >nul
)

echo [3/4] Telechargement des modeles : %MODELS_TO_PULL%
for %%m in (%MODELS_TO_PULL%) do ollama pull %%m

echo [4/4] Demarrage du moteur. Laisse cette fenetre ouverte, puis lance le jeu dans Godot.
cd moteur
python -m uvicorn engine:app --port 8000
pause
