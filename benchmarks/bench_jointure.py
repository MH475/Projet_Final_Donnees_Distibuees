# Projet final -- Malo Hery
"""Benchmark « Jointures Spark » : jointure de référence contre jointure optimisée.

    python -m benchmarks.bench_jointure --repetitions 3

Requête : popularité par catégorie = interactions Silver (plusieurs millions de lignes) jointes au référentiel
produits (10 000 lignes), puis comptées par catégorie et type d'événement.
Variantes (une seule chose change à chaque fois) :
  A_sort_merge   AQE coupé, diffusion coupée -> SortMergeJoin, les deux côtés passent par un shuffle
  B_broadcast    AQE coupé, indice F.broadcast(produits) -> BroadcastHashJoin, la grosse table ne bouge pas
  C_aqe_defaut   réglages par défaut de Spark 3.5 (AQE + diffusion automatique sous 10 Mo)
Chaque variante est exécutée N fois (écriture vers le format « noop » : tout est calculé, rien n'est écrit) ;
on garde la médiane. On vérifie que les trois variantes donnent exactement le même résultat.
"""
import argparse
import os
import statistics

from pyspark.sql import functions as F

from src.commun.config import PREUVES, Journal, lire, session, titre
from src.commun.mesures_spark import Mesureur

VARIANTES = {
    "A_sort_merge": {"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1"},
    "B_broadcast": {"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1"},
    "C_aqe_defaut": {"spark.sql.adaptive.enabled": "true", "spark.sql.autoBroadcastJoinThreshold": "10485760"},
}


def requete(spark, variante):
    it = lire(spark, "silver", "interactions").select("product_id", "event_type")
    pr = lire(spark, "silver", "produits").select("product_id", "categorie")
    if variante == "B_broadcast":
        pr = F.broadcast(pr)
    return it.join(pr, "product_id").groupBy("categorie", "event_type").agg(F.count("*").alias("nb"))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--repetitions", type=int, default=3)
    a = p.parse_args()
    spark = session("bench_jointure")
    m = Mesureur(spark, "JOIN")
    j = Journal("bench_jointure")
    n = lire(spark, "silver", "interactions").count()
    j.noter("volume", {"interactions_silver": n, "produits": lire(spark, "silver", "produits").count()})
    titre(f"Benchmark jointure : {n:,} interactions x produits, {a.repetitions} répétitions".replace(",", " "))
    resultats, references = {}, {}
    for nom, conf in VARIANTES.items():
        for k, v in conf.items():
            spark.conf.set(k, v)
        df = requete(spark, nom)
        os.makedirs(os.path.join(PREUVES, "plans"), exist_ok=True)
        with open(os.path.join(PREUVES, "plans", f"bench_jointure_{nom}.txt"), "w", encoding="utf-8") as f:
            f.write(m.plan(df, "formatted"))
        essais = []
        for i in range(a.repetitions):
            cle = f"{nom}_{i + 1}"
            with m.mesure(cle, df, afficher=False):
                df.write.format("noop").mode("overwrite").save()
            r = m.resultats[cle]
            essais.append(r)
            print(f"  {nom:14s} essai {i + 1} : {r['duree_s']:6.2f} s  shuffle {r['shuffle_ecrit_octets'] / 2**20:7.1f} Mo"
                  f"  jointure {','.join(r['jointures']) or '-'}  stages {r['stages']}")
        references[nom] = sorted(tuple(x) for x in df.collect())
        durees = [e["duree_s"] for e in essais]
        resultats[nom] = {"durees_s": durees, "mediane_s": statistics.median(durees),
                          "shuffle_mo": round(statistics.median(e["shuffle_ecrit_octets"] for e in essais) / 2**20, 2),
                          "jointure": essais[-1]["jointures"], "exchanges": essais[-1]["exchanges"],
                          "tasks_par_stage": essais[-1]["tasks_par_stage"],
                          "aqe_partitions": essais[-1]["aqe_partitions"]}
    egaux = len({tuple(v) for v in references.values()}) == 1
    titre("Bilan (médianes)")
    ref = resultats["A_sort_merge"]["mediane_s"]
    print(f"{'variante':15s}{'médiane (s)':>12}{'shuffle (Mo)':>14}{'gain':>8}  jointure")
    for nom, r in resultats.items():
        print(f"{nom:15s}{r['mediane_s']:>12.2f}{r['shuffle_mo']:>14.1f}{ref / r['mediane_s']:>7.1f}x  {','.join(r['jointure'])}")
    print(f"Résultats identiques dans les trois variantes : {egaux}")
    j.noter("resultats", resultats)
    j.noter("resultats_identiques", egaux)
    spark.stop()


if __name__ == "__main__":
    main()
