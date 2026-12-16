# Projet final -- Malo Hery
"""Relève, pour chaque action, ce que montre la Spark UI.

    from mesures_spark import Mesureur
    m = Mesureur(spark, "TP10")
    with m.mesure("0_reference", df):     # df : le DataFrame dont on garde le plan
        df.write.parquet(...)
    m.sauver("mesures_tp10.json")

Les chiffres viennent de l'API de la Spark UI (http://localhost:4040/api/v1) : ce sont exactement
ceux des onglets Jobs, Stages et SQL / DataFrame.
"""
import json
import statistics
import time
import urllib.request
from contextlib import contextmanager


def taille(o):
    """Taille lisible : 312 o, 4.1 Ko, 51.4 Mo."""
    if o < 1024:
        return f"{o} o"
    if o < 2**20:
        return f"{o / 1024:.1f} Ko"
    return f"{o / 2**20:.1f} Mo"


class Mesureur:
    def __init__(self, spark, prefixe="TP10"):
        self.spark = spark
        self.sc = spark.sparkContext
        self.ui = self.sc.uiWebUrl.rstrip("/")
        self.app = self.sc.applicationId
        self.prefixe = prefixe
        self.resultats = {}

    def _api(self, chemin):
        with urllib.request.urlopen(f"{self.ui}/api/v1/applications/{self.app}/{chemin}", timeout=60) as r:
            return json.load(r)

    def jobs_du_groupe(self, groupe):
        return sorted((j for j in self._api("jobs") if j.get("jobGroup") == groupe), key=lambda j: j["jobId"])

    def plan(self, df, mode="simple"):
        return self.sc._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), mode)

    @contextmanager
    def groupe(self, nom):
        """Range les jobs lancés dans ce bloc sous un nom, sans rien relever."""
        self.sc.setJobGroup(f"{self.prefixe}-{nom}", f"{self.prefixe}, {nom}")
        try:
            yield
        finally:
            self.sc.setLocalProperty("spark.jobGroup.id", None)

    @contextmanager
    def mesure(self, nom, df=None, afficher=True):
        groupe = f"{self.prefixe}-{nom}"
        self.sc.setJobGroup(groupe, f"{self.prefixe}, {nom}")
        t = time.time()
        try:
            yield
        finally:
            duree = time.time() - t
            self.sc.setLocalProperty("spark.jobGroup.id", None)
            time.sleep(2)                                    # laisse l'UI enregistrer les stages
            self._relever(nom, groupe, duree, df, afficher)

    # ------------------------------------------------------------------------------------------
    def _taches(self, sid, attempt):
        taches = self._api(f"stages/{sid}/{attempt}/taskList?length=100000")
        durees = sorted(t.get("duration", 0) for t in taches if t.get("status") == "SUCCESS")
        lignes = [t.get("taskMetrics", {}).get("shuffleReadMetrics", {}).get("recordsRead", 0) for t in taches]
        octets = [t.get("taskMetrics", {}).get("shuffleReadMetrics", {}).get("localBytesRead", 0)
                  + t.get("taskMetrics", {}).get("shuffleReadMetrics", {}).get("remoteBytesRead", 0) for t in taches]
        return {
            "duree_mediane_s": round(statistics.median(durees) / 1000, 2) if durees else 0,
            "duree_max_s": round(max(durees) / 1000, 2) if durees else 0,
            "lignes_shuffle_mediane": int(statistics.median(lignes)) if lignes else 0,
            "lignes_shuffle_max": max(lignes) if lignes else 0,
            "tasks_avec_donnees": sum(1 for x in lignes if x > 0),
            "octets_shuffle_mediane": int(statistics.median(octets)) if octets else 0,
            "octets_shuffle_max": max(octets) if octets else 0,
        }

    def _relever(self, nom, groupe, duree, df, afficher):
        jobs = self.jobs_du_groupe(groupe)
        stages = []
        for j in jobs:
            for sid in sorted(j["stageIds"]):
                for s in self._api(f"stages/{sid}"):
                    if s["status"] == "SKIPPED":
                        continue
                    st = {
                        "job": j["jobId"], "stage": sid, "tasks": s["numTasks"],
                        "nom": s["name"][:60],
                        "lu_octets": s.get("inputBytes", 0),
                        "shuffle_ecrit_octets": s.get("shuffleWriteBytes", 0),
                        "shuffle_lu_octets": s.get("shuffleReadBytes", 0),
                        "lu_cache": s.get("inputBytes", 0) == 0 and s.get("shuffleReadBytes", 0) == 0,
                    }
                    st.update(self._taches(sid, s["attemptId"]))
                    stages.append(st)
        stages.sort(key=lambda s: s["stage"])
        sql = self._sql(jobs)
        r = {"duree_s": round(duree, 2), "jobs": len(jobs), "stages": len(stages),
             "tasks_par_stage": [s["tasks"] for s in stages],
             "shuffle_ecrit_octets": sum(s["shuffle_ecrit_octets"] for s in stages),
             **sql, "detail": stages}
        if df is not None:
            r["plan"] = self.plan(df)
        self.resultats[nom] = r
        if afficher:
            self.afficher(nom)

    def afficher(self, nom):
        r = self.resultats[nom]
        print(f"\n→ Spark UI, {nom} : {r['jobs']} job(s), {r['stages']} stage(s), "
              f"tasks par stage = {r['tasks_par_stage']}, shuffle écrit {taille(r['shuffle_ecrit_octets'])}, "
              f"durée {r['duree_s']:.2f} s")
        if r["jointures"]:
            print(f"   jointure(s) exécutée(s) : {', '.join(r['jointures'])}")
        if r["exchanges"]:
            print(f"   Exchange exécutés : {r['exchanges']}")
        if r["aqe_partitions"]:
            print(f"   AQEShuffleRead : partitions après le shuffle = {r['aqe_partitions']}")
        for l in r["lectures"]:
            print(f"   lecture {l['table']:<12}: {l['fichiers_lus']} fichier(s), {l['lignes']} lignes")
        for s in r["detail"]:
            print(f"   stage {s['stage']:>3} : {s['tasks']:>4} tasks | lu {taille(s['lu_octets'])} "
                  f"| shuffle écrit {taille(s['shuffle_ecrit_octets'])} | shuffle lu {taille(s['shuffle_lu_octets'])}"
                  f" | durée des tasks : médiane {s['duree_mediane_s']} s, max {s['duree_max_s']} s")
            if s["shuffle_lu_octets"]:
                print(f"{'':10}lignes reçues par task : médiane {s['lignes_shuffle_mediane']:,}, "
                      f"max {s['lignes_shuffle_max']:,} ({s['tasks_avec_donnees']} tasks sur {s['tasks']} "
                      f"ont reçu des lignes)".replace(",", " "))

    def _sql(self, jobs):
        """Onglet SQL / DataFrame : scans, jointures et Exchange réellement exécutés."""
        ids = {j["jobId"] for j in jobs}
        res = {"lectures": [], "jointures": [], "exchanges": 0, "aqe_partitions": []}
        try:
            execs = self._api("sql?details=true&planDescription=false&length=1000")
        except Exception:
            return res
        for e in execs:
            if not ids & set(e.get("successJobIds", []) + e.get("runningJobIds", []) + e.get("failedJobIds", [])):
                continue
            for n in e.get("nodes", []):
                nom = n.get("nodeName", "")
                met = {m["name"]: m["value"] for m in n.get("metrics", [])}
                if nom.startswith("Scan") or nom.startswith("InMemoryTableScan"):
                    fichiers = met.get("number of files read", "-")
                    lignes = met.get("number of output rows", "?")
                    if nom.startswith("InMemory"):
                        table = "cache"
                    elif fichiers == "-":
                        continue        # scan resté dans le plan du cache, pas exécuté ici
                    else:
                        table = "commercants" if str(fichiers) == "1" else "paiements"
                    res["lectures"].append({"table": table, "fichiers_lus": fichiers, "lignes": lignes})
                elif "Join" in nom:
                    res["jointures"].append(nom)
                elif nom == "Exchange":
                    res["exchanges"] += 1
                elif nom.startswith("AQEShuffleRead"):
                    res["aqe_partitions"].append(met.get("number of partitions", "?"))
        return res

    def noter(self, cle, valeur):
        self.resultats[cle] = valeur

    def sauver(self, chemin):
        with open(chemin, "w", encoding="utf-8") as f:
            json.dump(self.resultats, f, indent=2, ensure_ascii=False)
        print(f"Mesures enregistrées dans {chemin}")
