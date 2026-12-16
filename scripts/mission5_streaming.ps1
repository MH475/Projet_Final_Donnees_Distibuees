# Projet final -- Malo Hery
# Mission 5 + expériences streaming + reprise après panne (mission 7) :
# Kafka (topics clicks, orders, payments) -> Spark Structured Streaming -> Delta.
#
#   powershell -ExecutionPolicy Bypass -File .\scripts\mission5_streaming.ps1
#   Options : -Essais normal,charge,qualite,reprise   -Duree 180   -SansPause
param(
    [string[]]$Essais = @("normal", "charge", "qualite", "reprise"),
    [int]$Duree = 180,
    [switch]$SansPause
)
. "$PSScriptRoot\commun.ps1"
$script:SansPause = $SansPause

# Topics : clicks clé user_id (l'ordre des clics d'un client est garanti dans sa partition), orders et payments
# clé order_id (la commande et son paiement tombent dans la même partition de leurs topics).
$TOPICS = @{ "clicks" = 6; "orders" = 3; "payments" = 3 }
function RecreerTopics {
    foreach ($t in $TOPICS.Keys) {
        docker exec pf-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic $t *> $null
    }
    Start-Sleep -Seconds 3
    foreach ($t in $TOPICS.Keys) {
        docker exec pf-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic $t `
            --partitions $TOPICS[$t] --replication-factor 1 *> $null
    }
    docker exec pf-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe 2>&1 |
        Select-String "PartitionCount" | ForEach-Object { "    " + $_.Line.Trim() } | ForEach-Object { [System.IO.File]::AppendAllText((Join-Path $RACINE "preuves\logs\mission5_topics.log"), "$_`n"); $_ } | Out-Host
}
function Producteur($essai, $debit, $duree, $scenario) {
    Cmd "producteur : --debit $debit --duree $duree --scenario $scenario --echelle 1 (en fond, preuves/logs/producteur_$essai.log)"
    docker exec -d -w /home/jovyan/work pf-spark bash -c "python generateur/generer_donnees_projet.py --flux --cible kafka --serveur kafka:9092 --debit $debit --duree $duree --scenario $scenario --echelle 1 > preuves/logs/producteur_$essai.log 2>&1"
}
function Nettoyer($essai) {
    docker exec -w /home/jovyan/work pf-spark bash -c "rm -rf data/lakehouse/flux/$essai data/checkpoints/$essai preuves/metriques/flux_$essai.jsonl" | Out-Null
}

Titre "Mission 5 : Kafka et Spark Structured Streaming (Malo Hery)"
VerifierDocker
DemarrerSpark @("kafka")
DansSpark "mission5_installation" "pip install -q kafka-python-ng 2>&1 | tail -1; echo client Kafka installé"
for ($i = 0; $i -lt 30; $i++) {
    docker exec pf-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list *> $null
    if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 2
}
Info "Kafka répond. Spark UI (onglet Structured Streaming) : http://localhost:4040"
Attendre

$plan = @{
    "normal"  = @{ debit = 100;  scenario = "normal";  texte = "débit stable de 100 clics/s" }
    "charge"  = @{ debit = 1000; scenario = "normal";  texte = "débit de 1000 clics/s (10 fois plus)" }
    "qualite" = @{ debit = 100;  scenario = "mix";     texte = "tardifs + doublons + invalides + skew à la fois" }
}
foreach ($essai in @("normal", "charge", "qualite")) {
    if ($Essais -notcontains $essai) { continue }
    $p = $plan[$essai]
    Titre "Essai « $essai » : $($p.texte), $Duree s"
    RecreerTopics
    Nettoyer $essai
    Producteur $essai $p.debit $Duree $p.scenario
    DansSpark "mission5_$essai" "python -m src.streaming.pipeline --essai $essai --duree $($Duree + 60)"
    DansSpark "mission5_$essai" "tail -3 preuves/logs/producteur_$essai.log; python -m src.streaming.mesures --essai $essai"
    Attendre
}

if ($Essais -contains "reprise") {
    Titre "Essai « reprise » : le driver est tué (kill -9) en plein traitement, puis relancé"
    RecreerTopics
    Nettoyer "reprise"
    Producteur "reprise" 100 240 "doublons"
    Cmd "pipeline en fond (preuves/logs/mission7_reprise_1.log)"
    docker exec -d -w /home/jovyan/work pf-spark bash -c "python -m src.streaming.pipeline --essai reprise --duree 0 > preuves/logs/mission7_reprise_1.log 2>&1"
    for ($s = 90; $s -gt 0; $s -= 15) { Info "le pipeline tourne... panne dans $s s"; Start-Sleep -Seconds 15 }
    $panne = Get-Date
    DansSpark "mission7_reprise" "echo PANNE `$(date -u +%H:%M:%S); python -m src.commun.processus --motif src.streaming.pipeline --signal 9"
    Info "Driver tué. Le producteur continue pendant 30 s, sans consommateur..."
    Start-Sleep -Seconds 30
    $reprise = Get-Date
    Info "Relance avec les MÊMES checkpoints (data/checkpoints/reprise) :"
    DansSpark "mission7_reprise" "echo REPRISE `$(date -u +%H:%M:%S); python -m src.streaming.pipeline --essai reprise --duree 200"
    Info ("Interruption : {0:N0} s entre la panne et la relance." -f ($reprise - $panne).TotalSeconds)
    DansSpark "mission7_reprise" "tail -3 preuves/logs/producteur_reprise.log; python -m src.streaming.mesures --essai reprise"
}

Titre "Fin de la mission 5"
Info "Journaux : preuves\logs\mission5_*.log, mission7_reprise*.log   Mesures : preuves\metriques\flux_*.jsonl, flux_mesures.json"
Info "Pour arrêter Kafka :  docker compose --profile kafka stop"
