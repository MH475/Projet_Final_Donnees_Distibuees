# Projet final -- Malo Hery
"""Mission 2 : créer le schéma CockroachDB et l'alimenter depuis la couche Silver (Spark JDBC).

    python -m src.bases.charger_cockroach --mois 2026-11

Seules les lignes valides de Silver sont chargées : les contraintes (clés étrangères, CHECK, UNIQUE) les
refuseraient de toute façon. Ordre imposé par les clés étrangères : clients, produits, stocks, commandes,
lignes, paiements. Le chargement est idempotent : les tables sont vidées (TRUNCATE ... CASCADE) avant.
"""
import argparse
import os
import time

from pyspark.sql import Window, functions as F

from src.commun.config import RACINE, Journal, lire, session, titre
from src.bases.crdb import JDBC, connecter, executer_fichier


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mois", default="2026-11", help="'2026-10', '2026-11' ou 'tous'")
    p.add_argument("--stock-initial", type=int, default=100000)
    a = p.parse_args()
    j = Journal("cockroach")

    titre("CockroachDB : schéma")
    with connecter(base=False, autocommit=True) as c:
        executer_fichier(c, os.path.join(RACINE, "sql", "schema.sql"))
        c.execute("SET database = ecommerce")
        c.execute("TRUNCATE clients, produits, stocks, commandes, lignes_commande, paiements CASCADE")
        print("Schéma créé (ou déjà présent), tables vidées.")

    spark = session("charger_cockroach", paquets=("postgres",))
    commandes = lire(spark, "silver", "commandes")
    if a.mois != "tous":
        commandes = commandes.filter(F.col("mois") == a.mois)
    commandes = commandes.select("order_id", "user_id", F.col("montant").cast("decimal(12,2)").alias("montant"),
                                 "statut", "date_commande", "nb_articles")
    ids = commandes.select("order_id")
    lignes = (lire(spark, "silver", "lignes_commande").join(ids, "order_id")
              .withColumn("num_ligne", F.row_number().over(Window.partitionBy("order_id").orderBy("product_id",
                                                                                                    "quantite")))
              .select("order_id", "num_ligne", "product_id", "quantite",
                      F.col("prix_unitaire").cast("decimal(10,2)").alias("prix_unitaire")))
    paiements = (lire(spark, "silver", "paiements").filter("commande_valide").join(ids, "order_id")
                 .select("payment_id", "order_id", F.col("montant").cast("decimal(12,2)").alias("montant"),
                         "statut", "moyen", "date_paiement"))
    produits = lire(spark, "silver", "produits").select("product_id", "categorie",
                                                         F.col("prix").cast("decimal(10,2)").alias("prix"))
    tables = [
        ("clients", lire(spark, "silver", "clients")),
        ("produits", produits),
        ("stocks", produits.select("product_id", F.lit(a.stock_initial).alias("quantite"))),
        ("commandes", commandes),
        ("lignes_commande", lignes),
        ("paiements", paiements),
    ]
    titre(f"CockroachDB : chargement depuis Silver (mois : {a.mois})")
    mesures = {}
    for table, df in tables:
        t = time.time()
        (df.coalesce(6).write.format("jdbc").mode("append")
         .option("url", JDBC).option("dbtable", table).option("user", "root")
         .option("driver", "org.postgresql.Driver").option("batchsize", 2000)
         .option("isolationLevel", "NONE").save())
        d = time.time() - t
        n = df.count()
        mesures[table] = {"lignes": n, "duree_s": round(d, 1), "lignes_par_s": round(n / d)}
        print(f"  {table:16s} {n:>9,} lignes en {d:6.1f} s ({n / d:,.0f} lignes/s)".replace(",", " "))
    j.noter("chargement", {"mois": a.mois, "tables": mesures})
    spark.stop()


if __name__ == "__main__":
    main()
