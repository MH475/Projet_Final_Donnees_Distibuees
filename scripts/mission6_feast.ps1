# Projet final -- Malo Hery
# Mission 6 (bonus) : variables pour l'IA calculées par Spark et servies par Feast, sans fuite d'information.
# Prérequis : mission3_4_batch.ps1 (Silver et Gold à l'échelle 1).
#
#   powershell -ExecutionPolicy Bypass -File .\scripts\mission6_feast.ps1
param([switch]$SansPause)
. "$PSScriptRoot\commun.ps1"
$script:SansPause = $SansPause

Titre "Mission 6 : Feast (Malo Hery)"
VerifierDocker
DemarrerSpark
Titre "1. Variables calculées par Spark (instantanés quotidiens de novembre)"
DansSpark "mission6_feast" "python -m src.feast.features_spark --du 2026-11-01 --au 2026-11-30"
Titre "2. Feast dans un environnement Python à part (~/feast), puis feast apply"
docker exec pf-spark test -x /home/jovyan/feast/bin/feast
if ($LASTEXITCODE -ne 0) {
    Info "Installation de Feast et deltalake (1 à 3 minutes, une seule fois par conteneur)."
    DansSpark "mission6_feast" "python -m venv ~/feast && ~/feast/bin/pip install -q feast deltalake && ~/feast/bin/feast version"
}
DansSpark "mission6_feast" "cd src/feast/depot && ~/feast/bin/feast apply"
Attendre
Titre "3. Historique sans fuite, contrôle à la main, TTL, service en ligne"
DansSpark "mission6_feast" "~/feast/bin/python -m src.feast.feast_demo"
Titre "Fin de la mission 6"
Info "Journal : preuves\logs\mission6_feast.log   Mesures : preuves\metriques\feast.json"
