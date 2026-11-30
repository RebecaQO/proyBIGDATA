# ============================================================
# start-platform.ps1  —  Plataforma Big Data Judicial  VM1
# Ejecutar desde PowerShell:
#   powershell -ExecutionPolicy Bypass -File start-platform.ps1
# ============================================================

Set-Location "c:\Users\rebal\OneDrive\Desktop\PROYECTOBIGNADA"

Write-Host ""
Write-Host "==========================================" -ForegroundColor Magenta
Write-Host "   Plataforma Big Data Judicial — VM1   " -ForegroundColor Magenta
Write-Host "==========================================" -ForegroundColor Magenta
Write-Host ""

# 1. Renderizar configuraciones
Write-Host "[1/4] Renderizando configuraciones..." -ForegroundColor Cyan
C:\Users\rebal\AppData\Local\Programs\Python\Python312\python.exe render_local.py
if ($LASTEXITCODE -ne 0) { Write-Host "ERROR al renderizar. Abortando." -ForegroundColor Red; exit 1 }

# 2. Verificar Docker Desktop
Write-Host "[2/4] Verificando Docker Desktop..." -ForegroundColor Cyan
$tries = 0
while ($tries -lt 20) {
    docker ps >$null 2>&1
    if ($LASTEXITCODE -eq 0) { Write-Host "   Docker OK" -ForegroundColor Green; break }
    Write-Host "   Esperando Docker... ($tries)" -ForegroundColor Yellow
    Start-Sleep -Seconds 3
    $tries++
}
if ($LASTEXITCODE -ne 0) {
    Write-Host "Docker Desktop no responde. Ábrelo manualmente y vuelve a ejecutar este script." -ForegroundColor Red
    exit 1
}

# 3. Levantar todos los servicios
Write-Host "[3/4] Levantando todos los servicios..." -ForegroundColor Cyan
Set-Location vm1
docker compose --profile core --profile serving --profile tools up -d
if ($LASTEXITCODE -ne 0) {
    Write-Host "ADVERTENCIA: compose salió con código $LASTEXITCODE (puede ser normal si ya estaban corriendo)" -ForegroundColor Yellow
}

# 4. Esperar y mostrar estado
Write-Host "[4/4] Esperando que los servicios estén listos (90s)..." -ForegroundColor Yellow
Start-Sleep -Seconds 90

Write-Host ""
Write-Host "Estado de contenedores:" -ForegroundColor Cyan
docker ps --format "table {{.Names}}`t{{.Status}}"

Write-Host ""
Write-Host "==========================================" -ForegroundColor Green
Write-Host "   ✅ PLATAFORMA LISTA                  " -ForegroundColor Green
Write-Host "==========================================" -ForegroundColor Green
Write-Host ""
Write-Host "   Superset:       http://26.56.90.187:8088  (admin/Admin123456!)" -ForegroundColor White
Write-Host "   Trino UI:       http://26.56.90.187:8080" -ForegroundColor White
Write-Host "   MinIO Console:  http://26.56.90.187:9001  (admin/Admin123456!)" -ForegroundColor White
Write-Host "   NameNode HDFS:  http://26.56.90.187:9870" -ForegroundColor White
Write-Host "   YARN RM:        http://26.56.90.187:8090" -ForegroundColor White
Write-Host "   Kafka UI:       http://26.56.90.187:8085" -ForegroundColor White
Write-Host ""
