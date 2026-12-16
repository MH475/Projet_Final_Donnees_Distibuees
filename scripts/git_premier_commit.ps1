# Projet final -- Malo Hery
# Crée le dépôt Git local (si besoin), relève les versions de l'environnement, fait un commit et le pousse.
#
#   powershell -ExecutionPolicy Bypass -File .\scripts\git_premier_commit.ps1 -Email "vous@exemple.fr" -Depot "https://github.com/<compte>/<depot>.git"
#   Options : -Message "..." (message du commit)   -SansPush (commit local seulement)
param(
    [string]$Nom = "Malo Hery",
    [Parameter(Mandatory = $true)][string]$Email,
    [string]$Depot = "",
    [string]$Message = "Premier commit : architecture, docker-compose, Cassandra et CockroachDB, lakehouse Bronze/Silver/Gold, README",
    [switch]$SansPush
)
. "$PSScriptRoot\commun.ps1"
$script:SansPause = $true

Titre "Dépôt Git du projet (Malo Hery)"
if (-not (Get-Command git -ErrorAction SilentlyContinue)) {
    Erreur "git est introuvable. Installez Git for Windows (https://git-scm.com/download/win), rouvrez le terminal, puis relancez."
    exit 1
}

# 1. Versions de l'environnement (citées dans le README), écrites en UTF-8
$env_lignes = @("# Projet final -- Malo Hery", "# Environnement relevé le $(Get-Date -Format 'yyyy-MM-dd HH:mm')", "")
$env_lignes += "## docker version";              $env_lignes += (docker version 2>&1 | ForEach-Object { "$_" })
$env_lignes += ""; $env_lignes += "## docker compose version"; $env_lignes += (docker compose version 2>&1 | ForEach-Object { "$_" })
if (Get-Command kubectl -ErrorAction SilentlyContinue) {
    $env_lignes += ""; $env_lignes += "## kubectl version"; $env_lignes += (kubectl version 2>&1 | ForEach-Object { "$_" })
}
$env_lignes += ""; $env_lignes += "## git --version"; $env_lignes += (git --version 2>&1 | ForEach-Object { "$_" })
New-Item -ItemType Directory -Force -Path "preuves\logs" | Out-Null
[System.IO.File]::WriteAllText((Join-Path $RACINE "preuves\logs\environnement.log"), ($env_lignes -join "`n") + "`n", (New-Object System.Text.UTF8Encoding $false))
Info "Versions relevées dans preuves\logs\environnement.log"

# 2. Dépôt local
if (-not (Test-Path ".git")) {
    Cmd "git init -b main"
    git init -b main
}
git config user.name $Nom
git config user.email $Email
git config core.autocrlf true
Info "Auteur des commits : $Nom <$Email>"

# 3. Contenu du commit : vérifier qu'aucune donnée générée ni aucun secret n'y entre
git add -A
$fichiers = @(git diff --cached --name-only)
$interdits = $fichiers | Where-Object { $_ -match '^(data|donnees_brutes|flux|lakehouse|checkpoints)/|\.parquet$|(^|/)\.env$' }
if ($interdits) {
    Erreur "Fichiers qui ne doivent pas être versionnés :"; $interdits | ForEach-Object { Erreur "  $_" }
    git reset -q; exit 1
}
Info "$($fichiers.Count) fichiers dans le commit. Regardez la liste : seulement du code, des configs, de la doc et des preuves."
git status --short
if ($fichiers.Count -gt 0) {
    Cmd "git commit -m `"$Message`""
    git commit -q -m $Message
}
git log --oneline -5

# 4. Envoi vers le dépôt distant
if ($SansPush) { Info "Commit local uniquement (-SansPush)."; exit 0 }
if ($Depot) {
    if (git remote 2>$null | Select-String -SimpleMatch "origin") { git remote set-url origin $Depot } else { git remote add origin $Depot }
}
if (-not (git remote 2>$null | Select-String -SimpleMatch "origin")) { Erreur "Aucun dépôt distant : relancez avec -Depot <url>."; exit 1 }
Info "Envoi vers $(git remote get-url origin) : une fenêtre de connexion GitHub/GitLab peut s'ouvrir, connectez-vous dedans."
Cmd "git push -u origin main"
git push -u origin main
if ($LASTEXITCODE -eq 0) { Info "Poussé. Vérifiez sur la page du dépôt que le README s'affiche." } else { Erreur "Le push a échoué : lisez le message ci-dessus." }
