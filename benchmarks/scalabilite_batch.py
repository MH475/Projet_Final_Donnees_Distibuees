# Projet final -- Malo Hery
"""Benchmark « Scalabilité » batch : le pipeline complet Bronze -> Silver -> Gold à plusieurs volumes.

    python -m benchmarks.scalabilite_batch --echelles 0.1 0.5 1 --repetitions 1

Pour chaque échelle : génération des données (si absentes, graine 42), puis les trois couches, chacune dans un
processus Spark séparé (comme en production), chronométrées de bout en bout (démarrage de la JVM compris).
L'échelle 1 écrit dans le lakehouse principal (data/lakehouse) ; les autres dans data/lakehouse_e<échelle>.
Débit = interactions Bronze / durée totale.
"""
import argparse
import json
import os
import statistics
import subprocess
import sys
import time

from src.commun.config import RACINE, Journal, titre


def nom_echelle(e):
    return "e" + str(e).replace(".", "")


def lancer(cmd, env):
    t = time.time()
    r = subprocess.run(cmd, cwd=RACINE, env=env, capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stdout[-2000:], r.stderr[-3000:])
        raise SystemExit(f"échec : {' '.join(cmd)}")
    return round(time.time() - t, 2)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--echelles", type=float, nargs="+", default=[0.1, 0.5, 1])
    p.add_argument("--repetitions", type=int, default=1)
    a = p.parse_args()
    j = Journal("scalabilite_batch")
    py = sys.executable
    res = {}
    for e in a.echelles:
        n = nom_echelle(e)
        source = f"data/brut/{n}"
        lakehouse = "data/lakehouse" if e == 1 else f"data/lakehouse_{n}"
        titre(f"Échelle {e} : {source} -> {lakehouse}")
        if not os.path.exists(os.path.join(RACINE, source, "_resume.json")):
            d = lancer([py, "generateur/generer_donnees_projet.py", "--echelle", str(e), "--sortie", source], os.environ)
            print(f"  génération : {d} s")
        resume = json.load(open(os.path.join(RACINE, source, "_resume.json"), encoding="utf-8"))
        env = dict(os.environ, PROJET_LAKEHOUSE=lakehouse)
        essais = []
        for i in range(a.repetitions):
            d = {"bronze": lancer([py, "-m", "src.batch.bronze", "--source", source], env)}
            d["silver"] = lancer([py, "-m", "src.batch.silver", "--source", source], env)
            d["gold"] = lancer([py, "-m", "src.batch.gold"], env)
            d["total"] = round(sum(d.values()), 2)
            essais.append(d)
            print(f"  essai {i + 1} : bronze {d['bronze']} s, silver {d['silver']} s, gold {d['gold']} s, "
                  f"total {d['total']} s")
        med = {k: statistics.median(x[k] for x in essais) for k in essais[0]}
        lignes = resume["lignes"]["interactions"]
        res[str(e)] = {"lignes": resume["lignes"], "essais": essais, "mediane": med,
                       "debit_interactions_par_s": round(lignes / med["total"]),
                       "taille_brute_mo": round(sum(os.path.getsize(os.path.join(dp, f)) for dp, _, fs in
                                                    os.walk(os.path.join(RACINE, source)) for f in fs) / 2**20, 1)}
        j.noter("resultats", res)
    titre("Bilan")
    print(f"{'échelle':>8}{'interactions':>14}{'Mo bruts':>10}{'bronze':>8}{'silver':>8}{'gold':>8}{'total':>8}{'lignes/s':>11}")
    for e, r in res.items():
        m = r["mediane"]
        print(f"{e:>8}{r['lignes']['interactions']:>14,}{r['taille_brute_mo']:>10}{m['bronze']:>8}{m['silver']:>8}"
              f"{m['gold']:>8}{m['total']:>8}{r['debit_interactions_par_s']:>11,}".replace(",", " "))


if __name__ == "__main__":
    main()
