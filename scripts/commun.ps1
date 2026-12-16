# Projet final -- Malo Hery
# Fonctions communes aux scripts de démonstration (à charger avec : . "$PSScriptRoot\commun.ps1")
$ErrorActionPreference = "Continue"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
$RACINE = Split-Path -Parent $PSScriptRoot
Set-Location -Path $RACINE

function Titre($t)  { Write-Host ""; Write-Host ("=" * 78) -ForegroundColor Cyan; Write-Host " $t" -ForegroundColor Cyan; Write-Host ("=" * 78) -ForegroundColor Cyan }
function Info($t)   { Write-Host "  $t" -ForegroundColor Green }
function Cmd($t)    { Write-Host "  PS> $t" -ForegroundColor Yellow }
function Erreur($t) { Write-Host "  $t" -ForegroundColor Red }
function Attendre($t = "[Entrée] pour continuer") {
    if (-not $script:SansPause) { Write-Host $t -ForegroundColor White; Read-Host ">" | Out-Null }
}
# Programme natif : stderr affiché comme du texte normal
function Natif {
    param([string]$Exe, [string[]]$Arguments)
    & $Exe @Arguments 2>&1 | ForEach-Object {
        if ($_ -is [System.Management.Automation.ErrorRecord]) { $_.Exception.Message } else { $_ }
    } | Out-Host
    return $LASTEXITCODE
}
# Commande lancée dans le conteneur Spark ; sa sortie est aussi ajoutée à preuves/logs/<journal>.log
function DansSpark($journal, $commande) {
    Write-Host ""
    Cmd $commande
    $date = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    $trace = $commande -replace "'", "'\''"         # la commande, recopiée telle quelle dans le journal
    docker exec -w /home/jovyan/work pf-spark bash -c "mkdir -p preuves/logs; echo '' >> preuves/logs/$journal.log; echo '### $date' >> preuves/logs/$journal.log; echo '> $trace' >> preuves/logs/$journal.log; ( $commande ) 2>&1 | grep --line-buffered -v -E 'WARN|SLF4J|NativeCodeLoader|Ivy Default|:: resolution|:: retrieving|artifacts copied|confs: \[default\]|found .* in central|downloading https|\[SUCCESSFUL \]|^\s*$|setLogLevel|loading settings' | tee -a preuves/logs/$journal.log"
    return $LASTEXITCODE
}
# Commande lancée dans un conteneur de base (pf-cassandra, pf-crdb1...) où le projet est monté sur /projet ;
# le journal est écrit par tee dans le conteneur (UTF-8), pas par PowerShell (qui écrirait de l'UTF-16).
function DansConteneur($conteneur, $journal, $commande) {
    Write-Host ""
    Cmd "docker exec $conteneur $commande"
    $date = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    $trace = $commande -replace "'", "'\''"
    docker exec -w /projet $conteneur bash -c "mkdir -p preuves/logs; echo '' >> preuves/logs/$journal.log; echo '### $date' >> preuves/logs/$journal.log; echo '> [$conteneur] $trace' >> preuves/logs/$journal.log; ( $commande ) 2>&1 | tee -a preuves/logs/$journal.log"
    return $LASTEXITCODE
}
function VerifierDocker {
    docker info --format "{{.ServerVersion}}" *> $null
    if ($LASTEXITCODE -ne 0) { Erreur "Docker ne répond pas : lancez Docker Desktop puis relancez."; Read-Host "[Entrée] pour fermer" | Out-Null; exit 1 }
}
# Démarre le conteneur Spark (et les profils demandés) ; le volume data/ appartient à jovyan
function DemarrerSpark([string[]]$profils = @()) {
    foreach ($c in @("tp-spark")) {
        if ((docker ps -q --filter "name=^$c$" 2>$null)) { Info "Arrêt du conteneur $c d'un TP (ports 8888/4040 occupés)"; Natif docker @("rm", "-f", $c) | Out-Null }
    }
    $compose = @("compose", "--profile", "spark")
    foreach ($p in $profils) { $compose += @("--profile", $p) }
    $compose += @("up", "-d")
    Cmd ("docker " + ($compose -join " "))
    Natif docker $compose | Out-Null
    for ($i = 0; $i -lt 30; $i++) { if ((docker inspect -f "{{.State.Running}}" pf-spark 2>$null) -eq "true") { break }; Start-Sleep -Seconds 2 }
    docker exec -u root pf-spark bash -c "mkdir -p /home/jovyan/work/data && chown -R 1000:100 /home/jovyan/work/data" | Out-Null
    Info "Conteneur pf-spark prêt (JupyterLab http://localhost:8888, Spark UI http://localhost:4040)."
}
