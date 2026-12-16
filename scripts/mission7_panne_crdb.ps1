# Projet final -- Malo Hery
# Mission 7 : protocole de panne sur le cluster CockroachDB (3 nœuds, réplication x3, Raft).
# Une charge transactionnelle tourne 180 s ; pendant ce temps :
#   t = 40 s   arrêt de crdb3            -> 2 nœuds sur 3 : la majorité Raft existe encore, le service continue
#   t = 80 s   arrêt de crdb2            -> 1 nœud sur 3 : plus de majorité, les écritures sont bloquées (CP)
#   t = 110 s  redémarrage de crdb2      -> la majorité revient, le service reprend
#   t = 130 s  redémarrage de crdb3      -> le cluster est complet, les ranges se rééquilibrent
# Prérequis : mission2_bases.ps1 (schéma et données chargés).
#
#   powershell -ExecutionPolicy Bypass -File .\scripts\mission7_panne_crdb.ps1
param([switch]$SansPause)
. "$PSScriptRoot\commun.ps1"
$script:SansPause = $SansPause

Titre "Mission 7 : panne de nœuds CockroachDB pendant une charge transactionnelle (Malo Hery)"
VerifierDocker
DemarrerSpark @("cockroach")
docker exec pf-spark python -c "import psycopg" *> $null
if ($LASTEXITCODE -ne 0) { DansSpark "mission7_installation" "pip install -q psycopg[binary] 2>&1 | tail -1" | Out-Null }
for ($i = 0; $i -lt 40; $i++) {
    docker exec pf-crdb1 ./cockroach sql --insecure -e "SELECT 1" *> $null
    if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 3
}
Natif docker @("exec", "pf-crdb1", "./cockroach", "node", "status", "--insecure") | Out-Null
Info "Ouvrez la console http://localhost:8080 (Overview, puis Metrics) pour suivre la panne."
Attendre

$evenements = @()
function Evenement($t, $texte) {
    $script:evenements += [pscustomobject]@{ t_s = $t; heure = (Get-Date).ToUniversalTime().ToString("HH:mm:ss"); evenement = $texte }
    Write-Host ("  >>> t = {0,3} s : {1}" -f $t, $texte) -ForegroundColor Magenta
}

Cmd "charge : python -m src.bases.charge_panne_crdb --duree 180 (en fond, preuves/logs/mission7_panne_crdb.log)"
docker exec -d -w /home/jovyan/work pf-spark bash -c "python -m src.bases.charge_panne_crdb --duree 180 --sortie preuves/metriques/panne_crdb.json > preuves/logs/mission7_panne_crdb.log 2>&1"
$debut = Get-Date
function AttendreT($t) { while (((Get-Date) - $debut).TotalSeconds -lt $t) { Start-Sleep -Milliseconds 500 } }
Evenement 0 "début de la charge (3 nœuds)"
AttendreT 40;  docker stop pf-crdb3 | Out-Null; Evenement 40 "arrêt de crdb3 (reste 2 nœuds sur 3)"
AttendreT 80;  docker stop pf-crdb2 | Out-Null; Evenement 80 "arrêt de crdb2 (reste 1 nœud sur 3 : plus de majorité)"
AttendreT 110; docker start pf-crdb2 | Out-Null; Evenement 110 "redémarrage de crdb2 (2 nœuds sur 3)"
AttendreT 130; docker start pf-crdb3 | Out-Null; Evenement 130 "redémarrage de crdb3 (3 nœuds)"
AttendreT 190
$evenements | ConvertTo-Json | Out-File -Encoding utf8 "preuves\metriques\panne_crdb_evenements.json"

Titre "Déroulé seconde par seconde (extrait) et bilan"
Get-Content "preuves\logs\mission7_panne_crdb.log" | Select-Object -Last 200 | Out-Host
Natif docker @("exec", "pf-crdb1", "./cockroach", "node", "status", "--insecure") | Out-Null
Info "Détail complet : preuves\metriques\panne_crdb.json (+ panne_crdb_evenements.json)"
