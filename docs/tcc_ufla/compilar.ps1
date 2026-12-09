param([switch]$Abrir)
# Compila o TCC no formato UFLA (capa/ficha/agradecimentos/resumo/sumario + artigo anexado).
# Uso (na raiz do repositorio):  .\docs\tcc_ufla\compilar.ps1 [-Abrir]
$ErrorActionPreference = "Stop"
$env:PATH = "D:\texlive\2026\bin\windows;" + $env:PATH
Push-Location $PSScriptRoot
try {
    Remove-Item tcc_final_ufla.toc -ErrorAction SilentlyContinue
    1..3 | ForEach-Object {
        pdflatex -interaction=nonstopmode tcc_final_ufla.tex *> $null
        if ($LASTEXITCODE -ne 0) { throw "pdflatex falhou (veja tcc_final_ufla.log)" }
    }
    $pdf = Join-Path $PSScriptRoot "tcc_final_ufla.pdf"
    $dst = Join-Path $env:USERPROFILE ("Downloads\TCC_Rafael_Rezende_UFLA_" + (Get-Date -Format "yyyy-MM-dd") + ".pdf")
    Copy-Item $pdf $dst -Force
    Write-Host "OK: $pdf"
    Write-Host "Copia em: $dst"
    if ($Abrir) { Start-Process $dst }
} finally { Pop-Location }
