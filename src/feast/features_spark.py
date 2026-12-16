# Projet final -- Malo Hery
"""Mission 6 (bonus) : calcul des variables pour l'IA avec Spark, à partir de Silver.

    python -m src.feast.features_spark --du 2026-11-01 --au 2026-11-30

Une ligne par entité et par jour (grille complète, même pour un client inactif ce jour-là), datée du
LENDEMAIN à 00:00 : c'est le moment où les valeurs du jour J sont connues. Une valeur datée du jour même
serait utilisée par la jointure à date pour un événement de la journée, avec des informations du futur.
Client  : user_clicks_24h, user_orders_7d, user_total_spend_30d, user_avg_order_30d
Produit : product_popularity_24h, product_units_sold_7d
Sortie : data/feast/*.parquet (Parquet simple : la source « file » de Feast ne lit pas le journal Delta).
"""
import argparse
import os
import time

from pyspark.sql import Window, functions as F

from src.commun.config import DATA, Journal, lire, session, titre


def fenetre(cle, jours):
    """Les `jours` derniers jours, jour courant inclus (bornes en numéro de jour)."""
    return Window.partitionBy(cle).orderBy("num_jour").rangeBetween(-(jours - 1), 0)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--du", default="2026-11-01")
    p.add_argument("--au", default="2026-11-30")
    a = p.parse_args()
    # horodatages Parquet « ajustés UTC » : Feast (pandas) les relit comme des instants UTC, pas des heures locales
    spark = session("features_feast", conf={"spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS"})
    j = Journal("feast_features")
    titre(f"Variables pour l'IA : instantanés quotidiens du {a.du} au {a.au}")
    t0 = time.time()
    debut_calcul = F.date_sub(F.lit(a.du), 30)                      # 30 jours d'historique avant le 1er instantané
    jours = spark.sql(f"SELECT explode(sequence(date_sub(to_date('{a.du}'), 30), to_date('{a.au}'), interval 1 day)) AS jour")
    jours = jours.withColumn("num_jour", F.datediff("jour", F.lit("2026-01-01")))

    # ---- activité quotidienne des clients
    clics = (lire(spark, "silver", "interactions").filter(F.col("date_evenement") >= debut_calcul)
             .groupBy("user_id", F.col("date_evenement").alias("jour")).agg(F.count("*").alias("clics_jour")))
    cmd = (lire(spark, "silver", "commandes").filter("statut = 'payee'")
           .join(lire(spark, "silver", "paiements").filter("statut = 'valide'").select("order_id"), "order_id")
           .withColumn("jour", F.to_date("date_commande")).filter(F.col("jour") >= debut_calcul)
           .groupBy("user_id", "jour").agg(F.count("*").alias("cmd_jour"), F.sum("montant").alias("depense_jour")))
    grille = lire(spark, "silver", "clients").select("user_id").crossJoin(F.broadcast(jours))
    c = (grille.join(clics, ["user_id", "jour"], "left").join(cmd, ["user_id", "jour"], "left")
         .fillna(0, ["clics_jour", "cmd_jour", "depense_jour"]))
    c = (c.withColumn("user_clicks_24h", F.col("clics_jour").cast("long"))
          .withColumn("user_orders_7d", F.sum("cmd_jour").over(fenetre("user_id", 7)).cast("long"))
          .withColumn("cmd_30j", F.sum("cmd_jour").over(fenetre("user_id", 30)))
          .withColumn("user_total_spend_30d", F.round(F.sum("depense_jour").over(fenetre("user_id", 30)), 2))
          .withColumn("user_avg_order_30d", F.when(F.col("cmd_30j") > 0,
                                                   F.round(F.col("user_total_spend_30d") / F.col("cmd_30j"), 2))
                      .otherwise(F.lit(0.0)))
          .filter(F.col("jour") >= a.du)
          .withColumn("event_timestamp", F.to_timestamp(F.date_add("jour", 1)))      # connu le lendemain à 00:00
          .select("user_id", "event_timestamp", "user_clicks_24h", "user_orders_7d", "user_total_spend_30d",
                  "user_avg_order_30d"))
    sortie = os.path.join(DATA, "feast")
    c.repartition(4).write.mode("overwrite").parquet(os.path.join(sortie, "features_client.parquet"))

    # ---- produits
    inter_p = (lire(spark, "silver", "interactions").filter(F.col("date_evenement") >= debut_calcul)
               .groupBy("product_id", F.col("date_evenement").alias("jour")).agg(F.count("*").alias("inter_jour")))
    vendus = (lire(spark, "gold", "fait_ventes").filter(F.col("date") >= debut_calcul)
              .groupBy("product_id", F.col("date").alias("jour")).agg(F.sum("quantite").alias("unites_jour")))
    gp = lire(spark, "silver", "produits").select("product_id").crossJoin(F.broadcast(jours))
    pr = (gp.join(inter_p, ["product_id", "jour"], "left").join(vendus, ["product_id", "jour"], "left")
          .fillna(0, ["inter_jour", "unites_jour"])
          .withColumn("product_popularity_24h", F.col("inter_jour").cast("long"))
          .withColumn("product_units_sold_7d", F.sum("unites_jour").over(fenetre("product_id", 7)).cast("long"))
          .filter(F.col("jour") >= a.du)
          .withColumn("event_timestamp", F.to_timestamp(F.date_add("jour", 1)))
          .select("product_id", "event_timestamp", "product_popularity_24h", "product_units_sold_7d"))
    pr.coalesce(1).write.mode("overwrite").parquet(os.path.join(sortie, "features_produit.parquet"))

    nc = spark.read.parquet(os.path.join(sortie, "features_client.parquet")).count()
    np_ = spark.read.parquet(os.path.join(sortie, "features_produit.parquet")).count()
    print(f"{nc:,} instantanés client, {np_:,} instantanés produit en {time.time() - t0:.0f} s".replace(",", " "))
    j.noter("instantanes", {"client": nc, "produit": np_, "du": a.du, "au": a.au,
                            "duree_s": round(time.time() - t0, 1)})
    spark.stop()


if __name__ == "__main__":
    main()
