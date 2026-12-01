@echo off
setlocal
title Mi Jobzen - Iniciando sistema...
cd /d "%~dp0"

echo ==================================================
echo   1. Verificando Python y pip...
echo ==================================================

python -c "import sys; print(sys.version)" >nul 2>&1
if not errorlevel 1 goto python_ok

echo [AVISO] Python no esta instalado o no esta en el PATH.
echo Descargando la ultima version oficial de Python para Windows...

powershell -NoProfile -ExecutionPolicy Bypass -Command "$ver = (Invoke-RestMethod 'https://endoflife.date/api/python.json')[0].latest; $url = \"https://www.python.org/ftp/python/$ver/python-$ver-amd64.exe\"; Write-Host \"Descargando Python $ver...\"; Invoke-WebRequest -Uri $url -OutFile \"$env:TEMP\python_installer.exe\""

if not exist "%TEMP%\python_installer.exe" (
    echo [ERROR] No se pudo descargar Python automaticamente. Revisa tu conexion a internet.
    pause
    exit /b 1
)

echo Instalando Python y pip (acepta la ventana de permisos de Windows si aparece)...
start /wait "" "%TEMP%\python_installer.exe" /quiet InstallAllUsers=1 PrependPath=1 Include_pip=1
del "%TEMP%\python_installer.exe" >nul 2>&1

echo.
echo Python instalado. Reiniciando consola para cargar el nuevo PATH...
timeout /t 2 /nobreak >nul
start "" "%~f0"
exit /b 0

:python_ok
echo Python detectado correctamente.

python -m pip --version >nul 2>&1
if not errorlevel 1 goto pip_ok

echo [AVISO] pip no detectado. Instalando pip...
python -m ensurepip --upgrade
if errorlevel 1 (
    echo [ERROR] No se pudo instalar pip automaticamente.
    pause
    exit /b 1
)

:pip_ok
echo pip detectado correctamente.

if exist ".venv" goto activar_venv
echo Creando entorno virtual .venv...
python -m venv .venv

:activar_venv
call ".venv\Scripts\activate.bat"

echo.
echo ==================================================
echo   2. Verificando e instalando librerias Python...
echo ==================================================
python -m pip install --upgrade pip >nul 2>&1
pip install -r requirements.txt

echo.
echo ==================================================
echo   3. Verificando librerias graficas GTK3 / PDF...
echo ==================================================

if exist "C:\Program Files\GTK3-Runtime Win64\bin" set "PATH=C:\Program Files\GTK3-Runtime Win64\bin;%PATH%"

python -c "import weasyprint" >nul 2>&1
if not errorlevel 1 goto gtk_ok

echo [AVISO] Falta GTK3 Runtime necesario para generar PDFs con WeasyPrint.
echo Descargando instalador oficial desde GitHub...

powershell -NoProfile -ExecutionPolicy Bypass -Command "$release = Invoke-RestMethod 'https://api.github.com/repos/tschoonj/GTK-for-Windows-Runtime-Environment-Installer/releases/latest'; $url = ($release.assets | Where-Object { $_.name -like '*win64.exe' } | Select-Object -First 1).browser_download_url; Invoke-WebRequest -Uri $url -OutFile \"$env:TEMP\gtk3_installer.exe\""

if not exist "%TEMP%\gtk3_installer.exe" (
    echo [ERROR] No se pudo descargar GTK3 automaticamente. Revisa tu conexion a internet.
    pause
    exit /b 1
)

echo Instalando GTK3 Runtime. Acepta la ventana de permisos de Windows si aparece...
start /wait "" "%TEMP%\gtk3_installer.exe" /S
del "%TEMP%\gtk3_installer.exe" >nul 2>&1
set "PATH=C:\Program Files\GTK3-Runtime Win64\bin;%PATH%"
echo GTK3 Runtime instalado correctamente.

:gtk_ok
echo Librerias graficas OK.

if exist ".env" goto iniciar_app

echo.
echo [AVISO] No se encontro el archivo .env. Se creara una plantilla ahora.
(
    echo GEMINI_API_KEY=
    echo APOLLO_API_KEY=
    echo SMTP_EMAIL=
    echo SMTP_PASSWORD=
) > .env
echo Abre el archivo .env, agrega tus claves y vuelve a ejecutar este .bat.
notepad .env
pause
exit /b 0

:iniciar_app
echo.
echo ==================================================
echo   Abriendo aplicacion en http://127.0.0.1:8000
echo   No cierres esta ventana mientras uses la app.
echo ==================================================

start "" cmd /c "timeout /t 3 /nobreak >nul && start http://127.0.0.1:8000"
uvicorn app:app --host 127.0.0.1 --port 8000

pause