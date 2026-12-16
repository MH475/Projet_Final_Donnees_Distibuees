# Projet final -- Malo Hery
# Mission 2 : Cassandra (1 nœud) et CockroachDB (3 nœuds) : schémas, chargement depuis Silver, requêtes de
# vérification, transaction métier et rollback. Prérequis : mission3_4_batch.ps1 (Silver et lakehouse_skew).
#
#   powershell -ExecutionPolicy Bypass -File .\scripts\mission2_bases.ps1
#   Options : -Etapes cassandra,cockroach,transaction (pour relancer une partie)   -SansPause
param([string]$Mois = "2026-11", [string]$Du = "2026-11-01", [string]$Au = "2026-11-07",
      [string[]]$Etapes = @("cassandra", "cockroach", "transaction"), [switch]$SansPause)
. "$PSScriptRoot\commun.ps1"
$script:SansPause = $SansPause

Titre "Mission 2 : Cassandra et CockroachDB (Malo Hery)"
VerifierDocker
DemarrerSpark @("cassandra", "cockroach")
DansSpark "mission2_installation" "pip install -q psycopg[binary] 2>&1 | tail -1; python -c 'import psycopg; print(psycopg.__version__)'"

Info "Attente de Cassandra (premier démarrage : 1 à 2 minutes)..."
for ($i = 0; $i -lt 60; $i++) {
    if ((docker inspect -f "{{.State.Health.Status}}" pf-cassandra 2>$null) -eq "healthy") { break }
    Start-Sleep -Seconds 5
}
Info "Cassandra : $(docker inspect -f '{{.State.Health.Status}}' pf-cassandra 2>$null)"
Info "Attente de CockroachDB..."
for ($i = 0; $i -lt 40; $i++) {
    docker exec pf-crdb1 ./cockroach sql --insecure -e "SELECT 1" *> $null
    if ($LASTEXITCODE -eq 0) { break }
    Start-Sleep -Seconds 3
}
Natif docker @("exec", "pf-crdb1", "./cockroach", "node", "status", "--insecure") | Out-Null
Info "Console CockroachDB : http://localhost:8080"
Attendre

# ------------------------------------------------------------------ Cassandra
if ($Etapes -contains "cassandra") {
    Titre "Cassandra : schéma, chargement (une semaine du scénario skew), requêtes"
    DansConteneur "pf-cassandra" "mission2_cassandra" "cqlsh -f cql/schema.cql"
    DansSpark "mission2_cassandra" "python -m src.bases.charger_cassandra --lakehouse data/lakehouse_skew --du $Du --au $Au"
    DansConteneur "pf-cassandra" "mission2_cassandra" "cqlsh --request-timeout=120 -f cql/requetes_verification.cql"
    Info "Tailles des partitions (nodetool tablestats) : comparez la partition maximale des tables avec et sans seau"
    DansConteneur "pf-cassandra" "mission2_cassandra" "nodetool flush ecommerce && nodetool tablestats ecommerce | grep -E 'Table:|Number of partitions|partition maximum bytes|partition mean bytes'"
    Attendre
}

# ------------------------------------------------------------------ CockroachDB
if ($Etapes -contains "cockroach") {
    Titre "CockroachDB : schéma et chargement depuis Silver (mois $Mois)"
    DansSpark "mission2_cockroach" "python -m src.bases.charger_cockroach --mois $Mois"
    DansConteneur "pf-crdb1" "mission2_cockroach" "/cockroach/cockroach sql --insecure -f sql/requetes_verification.sql"
    Info "Nœuds du cluster : regardez is_live, et la répartition des replicas et des leases entre les 3 nœuds"
    DansConteneur "pf-crdb1" "mission2_cockroach" "/cockroach/cockroach node status --insecure --ranges"
    Attendre
}

if ($Etapes -contains "transaction") {
    Titre "CockroachDB : transaction métier, rollback, paiement réémis, conflit SERIALIZABLE"
    DansSpark "mission2_transaction" "python -m src.bases.transaction_crdb"
    Info "Les contraintes refusent une donnée invalide (regardez les deux messages d'erreur, puis le comptage) :"
    DansConteneur "pf-crdb1" "mission2_transaction" "/cockroach/cockroach sql --insecure -f sql/insertions_invalides.sql"
}

Titre "Fin de la mission 2"
Info "Journaux : preuves\logs\mission2_*.log   Mesures : preuves\metriques\cassandra.json, cockroach.json, transaction.json"
Info "Pour arrêter les bases :  docker compose --profile cassandra --profile cockroach stop"
