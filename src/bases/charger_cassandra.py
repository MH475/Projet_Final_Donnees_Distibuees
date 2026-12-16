# Projet final -- Malo Hery
"""Mission 2 : alimenter Cassandra depuis la couche Silver (connecteur Spark-Cassandra).

    python -m src.bases.charger_cassandra --lakehouse data/lakehouse_skew --du 2026-11-01 --au 2026-11-07

On charge les interactions du scénario skew (P00042 = 40 % des interactions) pour que le point chaud soit
visible, sur une semaine par défaut (Cassandra tourne sur un seul nœud de 1 Go de tas). Le chargement est
idempotent : chaque table est vidée (TRUNCATE) puis réécrite ; une même ligne réécrite écrase la précédente
(même clé primaire), Cassandra ne crée pas de doublon.
"""
import argparse
import time

from pyspark.sql import functions as F

from src.commun.config import FORMAT, Journal, session, titre

SEAUX = 16


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--lakehouse", default="data/lakehouse_skew")
    p.add_argument("--du", default="2026-11-01")
    p.add_argument("--au", default="2026-11-07")
    p.add_argument("--hote", default="cassandra")
    a = p.parse_args()
    spark = session("charger_cassandra", paquets=("cassandra",),
                    conf={"spark.cassandra.connection.host": a.hote,
                          "spark.cassandra.output.concurrent.writes": "8",
                          "spark.cassandra.output.consistency.level": "LOCAL_QUORUM"})
    j = Journal("cassandra")
    it = (spark.read.format(FORMAT).load(f"{a.lakehouse}/silver/interactions")
          .filter((F.col("date_evenement") >= a.du) & (F.col("date_evenement") <= a.au)))
    it.cache()
    n = it.count()
    titre(f"Cassandra : {n:,} interactions du {a.du} au {a.au} ({a.lakehouse})".replace(",", " "))
    cibles = {
        "interactions_par_client": it.select(
            "user_id", F.date_format("event_ts", "yyyy-MM").alias("mois"), "event_ts", "event_id", "event_type",
            "product_id", "session_id", "order_id"),
        "interactions_par_produit_jour": it.select(
            "product_id", F.col("date_evenement").alias("jour"), "event_ts", "event_id", "event_type", "user_id"),
        "interactions_par_produit_jour_seau": it.select(
            "product_id", F.col("date_evenement").alias("jour"),
            F.pmod(F.hash("event_id"), F.lit(SEAUX)).alias("seau"),
            "event_ts", "event_id", "event_type", "user_id"),
        "compteurs_produit_jour": it.groupBy("product_id", F.col("date_evenement").alias("jour"), "event_type")
                                    .agg(F.count("*").alias("nb")),
    }
    mesures = {}
    for table, df in cibles.items():
        t = time.time()
        (df.write.format("org.apache.spark.sql.cassandra").mode("overwrite")
         .option("confirm.truncate", "true")
         .options(keyspace="ecommerce", table=table).save())
        d = time.time() - t
        lignes = df.count()
        mesures[table] = {"lignes": lignes, "duree_s": round(d, 1), "lignes_par_s": round(lignes / d)}
        print(f"  {table:36s} {lignes:>9,} lignes en {d:6.1f} s ({lignes / d:,.0f} lignes/s)".replace(",", " "))
    # relecture par le connecteur : la requête 1, pour un client présent dans la semaine chargée
    # (U092878, le même que dans cql/requetes_verification.cql ; U000042 n'a aucun événement du 1er au 7 novembre)
    hist = (spark.read.format("org.apache.spark.sql.cassandra")
            .options(keyspace="ecommerce", table="interactions_par_client").load()
            .filter("user_id = 'U092878' AND mois = '2026-11'"))
    print("\nHistorique de U092878 en novembre (relu depuis Cassandra) :")
    hist.select("event_ts", "event_type", "product_id").orderBy(F.desc("event_ts")).show(5, truncate=False)
    j.noter("chargement", {"lakehouse": a.lakehouse, "periode": [a.du, a.au], "interactions": n, "tables": mesures})
    spark.stop()


if __name__ == "__main__":
    main()
