# Projet final -- Malo Hery
# Mission 7 : Spark sur Kubernetes (Kubernetes intégré à Docker Desktop, cluster kubeadm à 1 nœud).
# Le job k8s/kpi_k8s.py est soumis en mode cluster avec 1, 2 puis 4 executors ; chaque changement d'état des
# pods est horodaté ; la durée du calcul est lue dans le journal du driver.
# Prérequis : Docker Desktop > Kubernetes > Create cluster (kubeadm) ; état « Active ».
#
#   powershell -ExecutionPolicy Bypass -File .\scripts\mission7_k8s.ps1
param([int[]]$Executors = @(1, 2, 4), [switch]$SansPause)
. "$PSScriptRoot\commun.ps1"
$script:SansPause = $SansPause
$LOG = Join-Path $RACINE "preuves\logs\mission7_k8s.log"
function Ecrire($t, $c = "Gray") { Write-Host $t -ForegroundColor $c; Add-Content -Encoding utf8 $LOG $t }
function K { & kubectl @args 2>&1 | ForEach-Object { if ($_ -is [System.Management.Automation.ErrorRecord]) { $_.Exception.Message } else { "$_" } } }
$NS = "ecommerce"

Titre "Mission 7 : Spark sur Kubernetes (Malo Hery)"
Ecrire "### $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')"
if (-not (Get-Command kubectl -ErrorAction SilentlyContinue)) { Erreur "kubectl introuvable : activez Kubernetes dans Docker Desktop."; exit 1 }
K config use-context docker-desktop | Out-Null
$ok = $false
for ($i = 0; $i -lt 60; $i++) { if ("$(K get nodes --no-headers)" -match " Ready ") { $ok = $true; break }; Start-Sleep -Seconds 3 }
if (-not $ok) { Erreur "Le cluster Kubernetes n'est pas prêt (Docker Desktop > Kubernetes)."; exit 1 }
K get nodes -o wide | ForEach-Object { Ecrire "  $_" }
Ecrire ("  Allouable : {0} cœurs, {1}" -f (K get nodes -o "jsonpath={.items[0].status.allocatable.cpu}"), (K get nodes -o "jsonpath={.items[0].status.allocatable.memory}"))
$IMAGE = "spark:3.5.3-scala2.12-java17-python3-ubuntu"
docker image inspect $IMAGE *> $null
if ($LASTEXITCODE -ne 0) { Cmd "docker pull $IMAGE"; docker pull $IMAGE }

Titre "Espace de noms, compte spark et droits ; le code du job dans un ConfigMap"
K apply -f k8s/spark-rbac.yaml | ForEach-Object { Ecrire "  $_" }
K -n $NS create configmap job-kpi --from-file=k8s/kpi_k8s.py --from-file=k8s/driver-template.yaml --dry-run=client -o yaml | kubectl apply -f - 2>&1 | ForEach-Object { Ecrire "  $_" }
Ecrire "  compte spark peut créer des pods : $(K auth can-i create pods -n $NS --as=system:serviceaccount:${NS}:spark)"
Ecrire "  compte default peut créer des pods : $(K auth can-i create pods -n $NS --as=system:serviceaccount:${NS}:default)"
Attendre

$bilan = @()
foreach ($n in $Executors) {
    Titre "Job kpi_k8s.py en mode cluster avec $n executor(s) (20 millions d'interactions)"
    K -n $NS delete pod spark-submit-kpi --ignore-not-found | Out-Null
    K -n $NS delete pod -l spark-role --ignore-not-found | Out-Null
    Start-Sleep -Seconds 3
    $tmp = Join-Path $env:TEMP "spark-submit-kpi-$n.yaml"
    (Get-Content -Raw "k8s/spark-submit-kpi.yaml") -replace "EXECUTORS", "$n" | Set-Content -Encoding utf8 $tmp
    K apply -f $tmp | ForEach-Object { Ecrire "  $_" }
    $vu = @{}; $debut = Get-Date; $max = 0; $pending = 0
    while (((Get-Date) - $debut).TotalSeconds -lt 600) {
        $lignes = K -n $NS get pods --no-headers -o "custom-columns=NOM:.metadata.name,ETAT:.status.phase,ROLE:.metadata.labels.spark-role"
        $exec = 0
        foreach ($l in $lignes) {
            $c = ($l -split "\s+") | Where-Object { $_ }
            if ($c.Count -lt 2) { continue }
            $role = if ($c.Count -ge 3 -and $c[2] -ne "<none>") { $c[2] } else { "soumission" }
            if ($role -eq "executor" -and $c[1] -eq "Running") { $exec++ }
            if ($role -eq "executor" -and $c[1] -eq "Pending") { $pending = [math]::Max($pending, 1) }
            if ($vu[$c[0]] -ne $c[1]) {
                $vu[$c[0]] = $c[1]
                Ecrire ("  +{0,6:N1} s  {1,-40} {2,-10} ({3})" -f ((Get-Date) - $debut).TotalSeconds, $c[0], $c[1], $role)
            }
        }
        $max = [math]::Max($max, $exec)
        foreach ($nom in @($vu.Keys)) {
            if ($vu[$nom] -ne "SUPPRIMÉ" -and -not ($lignes -match [regex]::Escape($nom))) {
                $vu[$nom] = "SUPPRIMÉ"; Ecrire ("  +{0,6:N1} s  {1,-40} SUPPRIMÉ" -f ((Get-Date) - $debut).TotalSeconds, $nom)
            }
        }
        $driver = $lignes | Where-Object { $_ -match "driver" }
        if ($driver -and ($driver -match "Succeeded|Failed") -and -not ($lignes -match "exec")) { break }
        Start-Sleep -Milliseconds 1500
    }
    $total = ((Get-Date) - $debut).TotalSeconds
    $res = K -n $NS logs -l spark-role=driver --tail=-1 | Select-String "RESULTAT"
    $res | ForEach-Object { Ecrire "  $($_.Line)" }
    $calc = if ("$res" -match "duree_calcul_s=([\d\.]+)") { [double]$Matches[1] } else { $null }
    Ecrire ("  -> executors en marche simultanément : {0}/{1} ; calcul {2} s ; de la soumission à la fin {3:N0} s" -f $max, $n, $calc, $total) Green
    $bilan += [pscustomobject]@{ executors = $n; en_marche = $max; calcul_s = $calc; total_s = [math]::Round($total) }
    Attendre
}
Titre "Bilan"
$bilan | Format-Table -AutoSize | Out-String | ForEach-Object { Ecrire $_ }
$bilan | ConvertTo-Json | Out-File -Encoding utf8 "preuves\metriques\k8s.json"
K -n $NS delete pod spark-submit-kpi --ignore-not-found | Out-Null
K -n $NS delete pod -l spark-role=driver --ignore-not-found | Out-Null
Info "Pods supprimés. Pour libérer la mémoire : Docker Desktop > Kubernetes > Stop."
