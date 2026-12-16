# Projet final -- Malo Hery
# Missions 3 et 4 + expériences batch : lakehouse Delta (Bronze, Silver, Gold), versioning, jointures, skew,
# scalabilité. Toutes les sorties vont dans preuves/logs/ et preuves/metriques/.
#
#   Dans le terminal de Docker Desktop, à la racine du projet :
#     powershell -ExecutionPolicy Bypass -File .\scripts\mission3_4_batch.ps1
#   Options : -Echelles 0.1,0.5,1   -Repetitions 3   -SansPause   -Etapes pipeline,skew,versioning,jointure,bench_skew
param(
    [double[]]$Echelles = @(0.1, 0.5, 1),
    [int]$Repetitions = 3,
    [string[]]$Etapes = @("pipeline", "skew", "versioning", "jointure", "bench_skew"),
    [switch]$SansPause
)
. "$PSScriptRoot\commun.ps1"
$script:SansPause = $SansPause

Titre "Missions 3 et 4 : lakehouse et Spark batch (Malo Hery)"
Info "1. pipeline   : génération (graine 42) puis Bronze -> Silver -> Gold aux échelles $($Echelles -join ', ')"
Info "               (l'échelle 1 alimente le lakehouse principal data/lakehouse) ; mesure de scalabilité"
Info "2. skew       : même pipeline sur les données --skew 0.4 (data/lakehouse_skew)"
Info "3. versioning : historique Delta, lecture d'une version antérieure, RESTORE"
Info "4. jointure   : SortMergeJoin / broadcast / AQE, $Repetitions répétitions"
Info "5. bench_skew : équilibré / skew / salage / AQE / broadcast, $Repetitions répétitions"
Info "Durée totale : 30 à 45 minutes. Spark UI : http://localhost:4040 pendant chaque étape."
VerifierDocker
DemarrerSpark
Attendre

if ($Etapes -contains "pipeline") {
    Titre "1. Pipeline complet et scalabilité batch"
    $e = ($Echelles | ForEach-Object { $_.ToString([Globalization.CultureInfo]::InvariantCulture) }) -join " "
    DansSpark "mission3_pipeline" "python -m benchmarks.scalabilite_batch --echelles $e --repetitions 1"
    Attendre
}
if ($Etapes -contains "skew") {
    Titre "2. Données déséquilibrées (40 % des interactions sur P00042)"
    DansSpark "mission4_skew_pipeline" "test -f data/brut/e1_skew/_resume.json || python generateur/generer_donnees_projet.py --echelle 1 --skew 0.4 --sortie data/brut/e1_skew"
    DansSpark "mission4_skew_pipeline" "PROJET_LAKEHOUSE=data/lakehouse_skew python -m src.batch.bronze --source data/brut/e1_skew && PROJET_LAKEHOUSE=data/lakehouse_skew python -m src.batch.silver --source data/brut/e1_skew && PROJET_LAKEHOUSE=data/lakehouse_skew python -m src.batch.gold"
    Attendre
}
if ($Etapes -contains "versioning") {
    Titre "3. Versioning Delta Lake"
    DansSpark "mission3_versioning" "python -m src.batch.versioning"
    Attendre
}
if ($Etapes -contains "jointure") {
    Titre "4. Benchmark des jointures"
    DansSpark "mission4_bench_jointure" "python -m benchmarks.bench_jointure --repetitions $Repetitions"
    Attendre
}
if ($Etapes -contains "bench_skew") {
    Titre "5. Benchmark du skew"
    DansSpark "mission4_bench_skew" "python -m benchmarks.bench_skew --repetitions $Repetitions"
}
Titre "Fin des missions 3 et 4"
Info "Journaux : preuves\logs\   Mesures : preuves\metriques\   Plans d'exécution : preuves\plans\"
