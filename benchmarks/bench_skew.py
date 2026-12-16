# Projet final -- Malo Hery
"""Benchmark « Skew » : données équilibrées contre déséquilibrées, puis corrections.

    python -m benchmarks.bench_skew --lakehouse-normal data/lakehouse --lakehouse-skew data/lakehouse_skew

Requête : chaque interaction Silver est jointe aux ventes de son produit (gold/kpi_popularite_produit, une ligne par
produit), puis on calcule le CA « exposé » par catégorie et type d'événement. La jointure se fait sur product_id :
avec --skew 0.4, 40 % des interactions portent sur P00042 et finissent dans la même partition de shuffle.
Variantes :
  1_equilibre_smj   données normales, SortMergeJoin (AQE et diffusion coupés)
  2_skew_smj        données skew, même plan -> une task reçoit 40 % des lignes
  3_skew_salage     données skew, salage : la clé chaude est répartie sur S sous-clés (petite table dupliquée S fois)
  4_skew_aqe        données skew, AQE avec skewJoin activé (Spark coupe la partition trop grosse)
  5_skew_broadcast  données skew, diffusion de la petite table : plus de shuffle, plus de skew
Pour chaque variante : durée (médiane de N essais), durée médiane et maximale des tasks et lignes reçues par
task dans le stage de jointure. On vérifie que toutes les variantes skew donnent le même résultat.
"""
import argparse
import os
import statistics

from pyspark.sql import functions as F

from src.commun.config import Journal, session, titre, FORMAT, PREUVES
from src.commun.mesures_spark import Mesureur

SEL = 16          # nombre de sous-clés pour le salage

BASE = {"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1"}
VARIANTES = {
    "1_equilibre_smj": ("normal", BASE, "simple"),
    "2_skew_smj": ("skew", BASE, "simple"),
    "3_skew_salage": ("skew", BASE, "salage"),
    "4_skew_aqe": ("skew", {"spark.sql.adaptive.enabled": "true", "spark.sql.autoBroadcastJoinThreshold": "-1",
                            "spark.sql.adaptive.skewJoin.enabled": "true",
                            # seuils par défaut (256 Mo, 5 x la médiane) trop hauts pour nos volumes : abaissés.
                            # Les seuils portent sur les octets COMPRESSÉS du shuffle : la clé chaude (une seule
                            # valeur répétée) se compresse très bien, d'où un réglage calculé d'après la variante 2
                            # (voir regler_aqe). L'AQE découpe la partition chaude par blocs de sortie des mappers.
                            "spark.sql.adaptive.coalescePartitions.enabled": "false"}, "simple"),
    "5_skew_broadcast": ("skew", BASE, "broadcast"),
}


def tables(spark, lakehouse):
    it = spark.read.format(FORMAT).load(f"{lakehouse}/silver/interactions").select("product_id", "categorie",
                                                                                   "event_type")
    # ventes par produit, déjà agrégées en Gold (une ligne par produit) : lues telles quelles, pour que la
    # jointure lise directement deux shuffles (condition pour que l'AQE sache découper une partition)
    ventes = (spark.read.format(FORMAT).load(f"{lakehouse}/gold/kpi_popularite_produit")
              .select("product_id", F.col("chiffre_affaires").alias("ca_produit"),
                      F.col("quantite_vendue").alias("qte_produit")))
    return it, ventes


def requete(it, ventes, mode):
    if mode == "simple":
        j = it.join(ventes, "product_id")
    elif mode == "broadcast":
        j = it.join(F.broadcast(ventes), "product_id")
    else:                                            # salage : une sous-clé aléatoire côté gros, toutes côté petit
        it_s = it.withColumn("sel", (F.rand(7) * SEL).cast("int"))
        v_s = ventes.withColumn("sel", F.explode(F.sequence(F.lit(0), F.lit(SEL - 1))))
        j = it_s.join(v_s, ["product_id", "sel"]).drop("sel")
    return j.groupBy("categorie", "event_type").agg(F.count("*").alias("nb"),
                                                     F.round(F.sum("ca_produit"), 0).alias("ca_expose"))


def regler_aqe(spark, st):
    """Seuils AQE tirés des octets mesurés dans le stage de jointure de la variante 2 (skew, sans correction).
    Une partition est « skew » si elle dépasse à la fois le seuil absolu et facteur x la médiane : on place les deux
    à mi-chemin entre la médiane et la partition chaude ; taille cible des morceaux = la médiane.
    SEUIL_SKEW (ex. 1m) force le seuil et la cible, avec le facteur 3 de départ."""
    force = os.environ.get("SEUIL_SKEW")
    med = max(st["octets_shuffle_mediane"], 1)
    chaud = st["octets_shuffle_max"]
    if force:
        seuil = cible = force
        facteur = 3.0
    else:
        seuil, cible = f"{(med + chaud) // 2}b", f"{med}b"
        facteur = round(max(1.2, (1 + chaud / med) / 2), 2)
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", seuil)
    spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", cible)
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", str(facteur))
    print(f"  (AQE : seuil {seuil}, facteur {facteur}, taille cible {cible} ; partition chaude mesurée "
          f"{st['octets_shuffle_max']:,} o, médiane {st['octets_shuffle_mediane']:,} o)".replace(",", " "))
    return {"seuil": seuil, "facteur": facteur, "cible": cible, "octets_chaud": chaud, "octets_mediane": med}


def plan_final(df):
    """Plan physique après exécution : avec l'AQE, montre si la jointure a été marquée skew=true."""
    try:
        return df._jdf.queryExecution().executedPlan().toString()
    except Exception as e:                                    # pragma: no cover
        return f"plan indisponible : {e}"


def stage_jointure(r):
    """Le stage qui lit le shuffle des deux côtés et fait la jointure : celui qui reçoit le plus de lignes."""
    candidats = [s for s in r["detail"] if s["shuffle_lu_octets"] > 0]
    return max(candidats, key=lambda s: s["lignes_shuffle_max"]) if candidats else None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--lakehouse-normal", default="data/lakehouse")
    p.add_argument("--lakehouse-skew", default="data/lakehouse_skew")
    p.add_argument("--repetitions", type=int, default=3)
    a = p.parse_args()
    spark = session("bench_skew")
    m = Mesureur(spark, "SKEW")
    j = Journal("bench_skew")
    donnees = {"normal": tables(spark, a.lakehouse_normal), "skew": tables(spark, a.lakehouse_skew)}
    for nom, (it, _) in donnees.items():
        top = it.groupBy("product_id").count().orderBy(F.desc("count")).first()
        tot = it.count()
        print(f"{nom:7s}: {tot:,} interactions, produit le plus fréquent {top['product_id']} = {top['count']:,} "
              f"({100 * top['count'] / tot:.1f} %)".replace(",", " "))
        j.noter(f"donnees_{nom}", {"interactions": tot, "produit_max": top["product_id"],
                                   "part_max": round(top["count"] / tot, 4)})
    resultats, refs = {}, {}
    for nom, (jeu, conf, mode) in VARIANTES.items():
        for k, v in conf.items():
            spark.conf.set(k, v)
        if nom == "4_skew_aqe" and resultats.get("2_skew_smj", {}).get("stage_jointure"):
            j.noter("reglage_aqe", regler_aqe(spark, resultats["2_skew_smj"]["stage_jointure"]))
        it, ventes = donnees[jeu]
        df = requete(it, ventes, mode)
        essais = []
        for i in range(a.repetitions):
            cle = f"{nom}_{i + 1}"
            with m.mesure(cle, df, afficher=False):
                df.write.format("noop").mode("overwrite").save()
            essais.append(m.resultats[cle])
        st = stage_jointure(essais[-1])
        r = {"durees_s": [e["duree_s"] for e in essais],
             "mediane_s": statistics.median(e["duree_s"] for e in essais),
             "jointure": essais[-1]["jointures"],
             "stage_jointure": {k: st[k] for k in ("tasks", "duree_mediane_s", "duree_max_s", "lignes_shuffle_mediane",
                                                   "lignes_shuffle_max", "tasks_avec_donnees",
                                                   "octets_shuffle_mediane", "octets_shuffle_max")} if st else None}
        lignes = sorted(tuple(x) for x in df.collect())  # exécute aussi le plan propre à df (AQE finalisé)
        plan = plan_final(df)
        r["skew_join_aqe"] = "skew=true" in plan
        os.makedirs(os.path.join(PREUVES, "plans"), exist_ok=True)
        with open(os.path.join(PREUVES, "plans", f"bench_skew_{nom}.txt"), "w", encoding="utf-8") as f:
            f.write(f"# Projet final -- Malo Hery\n# bench_skew, variante {nom}, plan après exécution\n\n{plan}\n")
        resultats[nom] = r
        if jeu == "skew":
            refs[nom] = lignes
        s = r["stage_jointure"] or {}
        print(f"  {nom:17s} médiane {r['mediane_s']:6.2f} s | stage de jointure : {s.get('tasks')} tasks, "
              f"durée médiane {s.get('duree_mediane_s')} s / max {s.get('duree_max_s')} s, "
              f"lignes médiane {s.get('lignes_shuffle_mediane')} / max {s.get('lignes_shuffle_max')}"
              + (" | AQE skew=true" if r["skew_join_aqe"] else ""))
    egaux = len({tuple(v) for v in refs.values()}) == 1
    print(f"\nRésultats identiques entre les variantes sur données skew : {egaux}")
    j.noter("resultats", resultats)
    j.noter("resultats_identiques", egaux)
    spark.stop()


if __name__ == "__main__":
    main()
