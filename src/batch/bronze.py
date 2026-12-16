# Projet final -- Malo Hery
"""Couche Bronze : copie brute et rejouable des exports du simulateur, avec métadonnées d'ingestion.

    python -m src.batch.bronze --source donnees_brutes

Rien n'est corrigé ici : toutes les colonnes restent des chaînes (aucune perte si une valeur est mal formée),
doublons et lignes invalides compris. On ajoute seulement :
  _source_fichier  le fichier d'origine
  _ingestion_ts    l'heure d'ingestion
  _lot             l'identifiant du lot (une exécution = un lot = une version Delta)
Les interactions sont partitionnées par jour d'événement (texte brut, y compris les dates impossibles).
"""
import argparse
import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from src.commun.config import Journal, ecrire, session, titre, chemin, FORMAT

TABLES = {                      # table bronze -> (motif des fichiers source, colonne de partition)
    "clients": ("clients.csv", None),
    "produits": ("produits.csv", None),
    "commandes": ("commandes.csv", None),
    "lignes_commande": ("lignes_commande.csv", None),
    "paiements": ("paiements.csv", None),
    "interactions": ("interactions/part-*.csv", "_jour"),
}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--source", default="data/brut/e1")
    a = p.parse_args()
    lot = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    resume = json.load(open(os.path.join(a.source, "_resume.json"), encoding="utf-8"))
    j = Journal("bronze")
    j.noter("source", {"dossier": a.source, "echelle": resume["echelle"], "skew": resume["skew"], "lot": lot})
    spark = session("bronze")
    titre(f"Bronze : ingestion brute de {a.source} (échelle {resume['echelle']}, lot {lot}, format {FORMAT})")
    total = time.time()
    for table, (motif, partition) in TABLES.items():
        t = time.time()
        source = os.path.join(a.source, motif)
        if table == "interactions" and not os.path.isdir(os.path.join(a.source, "interactions")):
            source = os.path.join(a.source, "interactions.csv")       # petite échelle : un seul fichier
        df = (spark.read.option("header", True).option("inferSchema", False)   # tout en texte
              .csv(source)
              .withColumn("_source_fichier", F.element_at(F.split(F.input_file_name(), "/"), -1))
              .withColumn("_ingestion_ts", F.current_timestamp())
              .withColumn("_lot", F.lit(lot)))
        if partition == "_jour":
            df = df.withColumn("_jour", F.substring("event_ts", 1, 10))
        ecrire(df, "bronze", table, partition=partition)
        n = spark.read.format(FORMAT).load(chemin("bronze", table)).count()
        attendu = resume["lignes"][table]
        print(f"  {table:16s} {n:>10,} lignes (générateur : {attendu:,})  {time.time() - t:5.1f} s".replace(",", " "))
        j.noter(table, {"lignes": n, "attendu": attendu, "duree_s": round(time.time() - t, 2)})
    j.noter("duree_totale_s", round(time.time() - total, 2))
    print(f"Bronze terminé en {time.time() - total:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
