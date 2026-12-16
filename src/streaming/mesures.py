# Projet final -- Malo Hery
"""Mission 5 et expériences streaming : ce qu'un essai a réellement produit.

    python -m src.streaming.mesures --essai normal

Latence de bout en bout (définition retenue) : de la publication par le producteur (ts_envoi, horodaté au
moment de l'envoi à Kafka) à l'écriture du message en Bronze (_ecrit_a = début du micro-lot qui l'écrit).
Pour les fenêtres : délai d'émission = écriture du résultat - fin de la fenêtre (dominé par le watermark).
Débit traité = messages écrits en Bronze / durée entre le premier et le dernier micro-lot.
Contrôles : messages Kafka = messages Bronze (pas de perte), pas de fenêtre écrite deux fois (pas de doublon),
clics comptés en Gold = clics valides distincts - écartés par le watermark - fenêtres pas encore fermées.
"""
import argparse
import json
import os

from pyspark.sql import functions as F

from src.commun.config import FORMAT, LAKEHOUSE, Journal, session, titre
from src.streaming.pipeline import SCHEMA_CLIC, SCHEMA_PAIEMENT


def pct(df, col):
    r = df.select(F.expr(f"percentile_approx({col}, array(0.5, 0.95, 0.99))").alias("p"),
                  F.max(col).alias("mx")).first()
    return {"p50": round(r["p"][0], 3), "p95": round(r["p"][1], 3), "p99": round(r["p"][2], 3),
            "max": round(r["mx"], 3)} if r["p"] else None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--essai", default="normal")
    p.add_argument("--kafka", default="kafka:9092")
    p.add_argument("--sans-kafka", action="store_true")
    a = p.parse_args()
    out = os.path.join(LAKEHOUSE, "flux", a.essai)
    spark = session("mesures_flux", paquets=() if a.sans_kafka else ("kafka",))
    titre(f"Mesures de l'essai « {a.essai} »")
    res = {}

    bc = spark.read.format(FORMAT).load(f"{out}/bronze_clicks")
    c = bc.select("*", F.from_json("valeur", SCHEMA_CLIC).alias("j")).select("*", "j.*")
    c = (c.withColumn("ts_envoi", F.to_timestamp("ts_envoi"))
         .withColumn("latence_s", F.col("_ecrit_a").cast("double") - F.col("ts_envoi").cast("double")))
    n = c.count()
    duree = c.agg((F.max("_ecrit_a").cast("double") - F.min("_ecrit_a").cast("double")).alias("d")).first()["d"] or 1
    valides = c.filter("event_id IS NOT NULL AND user_id IS NOT NULL AND product_id IS NOT NULL "
                       "AND event_ts IS NOT NULL")
    res["clicks"] = {"bronze": n, "distincts": c.select("event_id").distinct().count(),
                     "valides_distincts": valides.select("event_id").distinct().count(),
                     "invalides": n - valides.count(),
                     "debit_traite_par_s": round(n / duree, 1), "duree_s": round(duree),
                     "latence_publication_bronze_s": pct(c, "latence_s"),
                     "micro_lots": c.select("_ecrit_a").distinct().count()}
    bp = spark.read.format(FORMAT).load(f"{out}/bronze_payments")
    pj = bp.select(F.from_json("valeur", SCHEMA_PAIEMENT).alias("j")).select("j.*")
    res["payments"] = {"bronze": bp.count(), "distincts": pj.select("payment_id").distinct().count()}

    if not a.sans_kafka:
        for topic in ("clicks", "payments"):
            k = (spark.read.format("kafka").option("kafka.bootstrap.servers", a.kafka).option("subscribe", topic)
                 .option("startingOffsets", "earliest").load())
            res[topic]["kafka"] = k.count()
            res[topic]["perdus"] = res[topic]["kafka"] - res[topic]["bronze"]

    g = spark.read.format(FORMAT).load(f"{out}/gold_clics_produit_minute")
    g = g.withColumn("delai_emission_s", F.col("ecrit_a").cast("double") - F.col("fin").cast("double"))
    res["clics_produit_minute"] = {
        "lignes": g.count(), "fenetres": g.select("debut").distinct().count(),
        "lignes_en_double": g.count() - g.select("debut", "product_id").distinct().count(),
        "clics_comptes": g.agg(F.sum("nb_clics")).first()[0],
        "delai_emission_s": pct(g, "delai_emission_s")}
    gp = spark.read.format(FORMAT).load(f"{out}/gold_paiements_5min")
    gp = gp.withColumn("delai_emission_s", F.col("ecrit_a").cast("double") - F.col("fin").cast("double"))
    res["paiements_5min"] = {"fenetres": gp.count(),
                             "fenetres_en_double": gp.count() - gp.select("debut").distinct().count(),
                             "montant_total": gp.agg(F.round(F.sum("montant_valide"), 2)).first()[0],
                             "delai_emission_s": pct(gp, "delai_emission_s")}
    print("\nFenêtres de paiements validés (5 min) :")
    gp.orderBy("debut").show(5, truncate=False)
    print("Top produits sur la dernière minute écrite :")
    g.filter(F.col("debut") == g.agg(F.max("debut")).first()[0]).orderBy(F.desc("nb_clics")).show(5, truncate=False)

    # progression enregistrée par le pipeline : débit, retard, événements écartés par le watermark
    journal = os.path.join(os.path.dirname(LAKEHOUSE), "..", "preuves", "metriques", f"flux_{a.essai}.jsonl")
    journal = os.path.normpath(journal)
    if os.path.exists(journal):
        lignes = [json.loads(l) for l in open(journal, encoding="utf-8")]
        cm = [l for l in lignes if l["requete"] == "clics_produit_minute"]
        res["progression"] = {
            "ecartes_watermark_total": sum(l["ecartes_watermark"] or 0 for l in cm),
            # la métrique Kafka arrive tantôt en nombre, tantôt en texte ("0") : convertie avant le max
            "retard_offsets_max": max(int(float(l["retard_offsets_max"] or 0)) for l in lignes) if lignes else None,
            "duree_lot_ms_max": max((l["triggerExecution_ms"] or 0) for l in lignes) if lignes else None}
    print(json.dumps(res, indent=2, ensure_ascii=False))
    Journal("flux_mesures").noter(a.essai, res)
    spark.stop()


if __name__ == "__main__":
    main()
