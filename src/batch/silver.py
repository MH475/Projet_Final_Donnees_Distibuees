# Projet final -- Malo Hery
"""Couche Silver : typer, dédupliquer, valider, enrichir ; isoler les lignes invalides en quarantaine.

    python -m src.batch.silver --source donnees_brutes

Ordre des opérations, pour chaque table :
  1. typer les colonnes (une valeur illisible devient NULL, elle ne fait pas échouer le job) ;
  2. dédupliquer sur l'identifiant métier (event_id, order_id, payment_id) : la réémission d'une même
     ligne ne doit compter qu'une fois (idempotence) ;
  3. appliquer les règles de qualité : la première règle violée donne le motif de rejet ;
  4. écrire les lignes valides en Silver et les autres dans quarantaine/<table> avec leur motif.
Le rapport preuves/metriques/silver.json compare ce qui a été trouvé à ce que le générateur a injecté
(_resume.json), règle par règle.
"""
import argparse
import json
import os
import time

from pyspark.sql import Window, functions as F

from src.commun.config import Journal, ecrire, lire, session, titre

DEBUT, FIN = "2026-10-01", "2026-12-01"                    # période des données (fin exclue)
TYPES_EVT = ["view", "add_to_cart", "remove_from_cart", "purchase"]
STATUTS_CMD = ["payee", "en_attente", "annulee", "remboursee"]
STATUTS_PAY = ["valide", "rembourse", "echoue", "en_cours"]
SEUIL_TARDIF_S = 120                                       # au-delà, l'événement est marqué tardif


def dedupliquer(df, cle):
    """Garde une ligne par identifiant : la première ingérée (les réémissions sont identiques)."""
    w = Window.partitionBy(cle).orderBy(F.col("_ingestion_ts"), F.col("_source_fichier"))
    return df.withColumn("_rang", F.row_number().over(w)).filter("_rang = 1").drop("_rang")


def motif(*regles):
    """Première règle violée -> motif de rejet ; NULL si la ligne est valide."""
    expr = F.lit(None).cast("string")
    for cond, nom in reversed(regles):
        expr = F.when(cond, F.lit(nom)).otherwise(expr)
    return expr


def separer(df, regles):
    df = df.withColumn("motif_rejet", motif(*regles))
    return df.filter("motif_rejet IS NULL").drop("motif_rejet"), df.filter("motif_rejet IS NOT NULL")


def compter_motifs(q):
    return {r["motif_rejet"]: r["n"] for r in q.groupBy("motif_rejet").agg(F.count("*").alias("n")).collect()}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--source", default="data/brut/e1", help="dossier du générateur (pour _resume.json)")
    a = p.parse_args()
    resume = json.load(open(os.path.join(a.source, "_resume.json"), encoding="utf-8"))
    j = Journal("silver")
    j.noter("echelle", resume["echelle"])
    spark = session("silver")
    titre(f"Silver : typage, déduplication, qualité (échelle {resume['echelle']})")
    t0 = time.time()
    rapport = {}

    # ---------------------------------------------------------------- référentiels
    clients = (lire(spark, "bronze", "clients")
               .select("user_id", F.to_date("date_inscription").alias("date_inscription"), "ville", "segment")
               .dropDuplicates(["user_id"]))
    produits = (lire(spark, "bronze", "produits")
                .select("product_id", "categorie", F.col("prix").cast("double").alias("prix"))
                .dropDuplicates(["product_id"]))
    ecrire(clients, "silver", "clients")
    ecrire(produits, "silver", "produits")
    clients = lire(spark, "silver", "clients")
    produits = lire(spark, "silver", "produits")
    ids_clients = clients.select(F.col("user_id").alias("_u"), F.lit(True).alias("_client_connu"))
    ids_produits = produits.select(F.col("product_id").alias("_p"), F.lit(True).alias("_produit_connu"))

    # ---------------------------------------------------------------- commandes
    b = lire(spark, "bronze", "commandes")
    n_bronze = b.count()
    cmd = dedupliquer(b, "order_id")
    n_dedup = cmd.count()
    lignes = lire(spark, "bronze", "lignes_commande").select(
        "order_id", "product_id", F.col("quantite").cast("int").alias("quantite"),
        F.col("prix_unitaire").cast("double").alias("prix_unitaire"))
    somme_lignes = lignes.groupBy(F.col("order_id").alias("_o")).agg(
        F.round(F.sum(F.col("quantite") * F.col("prix_unitaire")), 2).alias("_somme_lignes"))
    cmd = (cmd.select("order_id", "user_id", F.col("montant").cast("double").alias("montant"), "statut",
                      F.to_timestamp("date_commande", "yyyy-MM-dd HH:mm:ss").alias("date_commande"),
                      F.col("nb_articles").cast("int").alias("nb_articles"), "_ingestion_ts", "_lot")
           .join(F.broadcast(ids_clients), F.col("user_id") == F.col("_u"), "left")
           .join(somme_lignes, F.col("order_id") == F.col("_o"), "left"))
    valides, quarantaine = separer(cmd, [
        (F.col("order_id").isNull(), "order_id manquant"),
        (F.col("user_id").isNull(), "client manquant"),
        (F.col("_client_connu").isNull(), "client inconnu"),
        (F.col("montant").isNull() | (F.col("montant") < 0), "montant négatif ou manquant"),
        (~F.col("statut").isin(STATUTS_CMD), "statut inconnu"),
        (F.col("date_commande").isNull() | (F.col("date_commande") < DEBUT) | (F.col("date_commande") >= FIN),
         "date impossible"),
    ])
    valides = (valides.withColumn("montant_coherent", F.abs(F.col("montant") - F.col("_somme_lignes")) <= 0.01)
               .withColumn("mois", F.date_format("date_commande", "yyyy-MM"))
               .drop("_u", "_client_connu", "_o", "_somme_lignes"))
    ecrire(valides, "silver", "commandes", partition="mois")
    ecrire(quarantaine.drop("_u", "_client_connu", "_o", "_somme_lignes"), "quarantaine", "commandes")
    q = compter_motifs(quarantaine)
    rapport["commandes"] = {"bronze": n_bronze, "doublons_retires": n_bronze - n_dedup,
                            "rejets": q, "silver": n_dedup - sum(q.values()),
                            "montant_incoherent": valides.filter("NOT montant_coherent").count(),
                            "injectes": {"doublons": resume["injectes"]["doublons"]["commandes"],
                                         "invalides": resume["injectes"]["invalides"]["commandes"]}}
    commandes_ok = lire(spark, "silver", "commandes")
    toutes_cmd = cmd.select(F.col("order_id").alias("_o2"), F.lit(True).alias("_commande_connue"))
    cmd_valides = commandes_ok.select(F.col("order_id").alias("_o3"), F.col("montant").alias("_montant_cmd"),
                                      F.lit(True).alias("_commande_valide"))

    # ---------------------------------------------------------------- lignes de commande (rattachées aux commandes valides)
    lignes_ok = lignes.join(cmd_valides.select(F.col("_o3").alias("order_id")), "order_id", "inner")
    ecrire(lignes_ok, "silver", "lignes_commande")

    # ---------------------------------------------------------------- paiements
    b = lire(spark, "bronze", "paiements")
    n_bronze = b.count()
    pay = dedupliquer(b, "payment_id")
    n_dedup = pay.count()
    pay = (pay.select("payment_id", "order_id", F.col("montant").cast("double").alias("montant"), "statut", "moyen",
                      F.to_timestamp("date_paiement", "yyyy-MM-dd HH:mm:ss").alias("date_paiement"),
                      "_ingestion_ts", "_lot")
           .join(toutes_cmd, F.col("order_id") == F.col("_o2"), "left")
           .join(cmd_valides, F.col("order_id") == F.col("_o3"), "left"))
    valides, quarantaine = separer(pay, [
        (F.col("payment_id").isNull(), "payment_id manquant"),
        (F.col("_commande_connue").isNull(), "commande inconnue"),
        (F.col("montant").isNull() | (F.col("montant") <= 0), "montant négatif ou manquant"),
        (~F.col("statut").isin(STATUTS_PAY), "statut inconnu"),
        (F.col("date_paiement").isNull(), "date impossible"),
    ])
    valides = (valides
               .withColumn("commande_valide", F.coalesce(F.col("_commande_valide"), F.lit(False)))
               .withColumn("montant_egal_commande", F.abs(F.col("montant") - F.col("_montant_cmd")) <= 0.01)
               .withColumn("mois", F.date_format("date_paiement", "yyyy-MM"))
               .drop("_o2", "_commande_connue", "_o3", "_montant_cmd", "_commande_valide"))
    ecrire(valides, "silver", "paiements", partition="mois")
    ecrire(quarantaine.drop("_o2", "_commande_connue", "_o3", "_montant_cmd", "_commande_valide"),
           "quarantaine", "paiements")
    q = compter_motifs(quarantaine)
    pay_ok = lire(spark, "silver", "paiements")
    rapport["paiements"] = {"bronze": n_bronze, "doublons_retires": n_bronze - n_dedup, "rejets": q,
                            "silver": n_dedup - sum(q.values()),
                            "rattaches_a_une_commande_en_quarantaine": pay_ok.filter("NOT commande_valide").count(),
                            "injectes": {"doublons": resume["injectes"]["doublons"]["paiements"],
                                         "invalides": resume["injectes"]["invalides"]["paiements"]}}

    # ---------------------------------------------------------------- interactions
    b = lire(spark, "bronze", "interactions")
    n_bronze = b.count()
    it = dedupliquer(b, "event_id")
    n_dedup = it.count()
    it = (it.select("event_id", "user_id", "product_id", "session_id", "event_type",
                    F.to_timestamp("event_ts", "yyyy-MM-dd HH:mm:ss").alias("event_ts"),
                    F.to_timestamp("ingestion_ts", "yyyy-MM-dd HH:mm:ss").alias("reception_ts"),
                    F.when(F.col("order_id") == "", None).otherwise(F.col("order_id")).alias("order_id"),
                    "_ingestion_ts", "_lot")
          .join(F.broadcast(ids_clients), F.col("user_id") == F.col("_u"), "left")
          .join(F.broadcast(ids_produits), F.col("product_id") == F.col("_p"), "left"))
    valides, quarantaine = separer(it, [
        (F.col("event_id").isNull(), "event_id manquant"),
        (F.col("user_id").isNull(), "client manquant"),
        (F.col("_client_connu").isNull(), "client inconnu"),
        (F.col("product_id").isNull() | F.col("_produit_connu").isNull(), "produit inconnu"),
        (~F.col("event_type").isin(TYPES_EVT), "type d'événement inconnu"),
        (F.col("event_ts").isNull() | (F.col("event_ts") < DEBUT) | (F.col("event_ts") >= FIN), "date impossible"),
    ])
    valides = (valides.drop("_u", "_client_connu", "_p", "_produit_connu")
               .withColumn("retard_reception_s", F.col("reception_ts").cast("long") - F.col("event_ts").cast("long"))
               .withColumn("est_tardif", F.col("retard_reception_s") >= SEUIL_TARDIF_S)
               .withColumn("date_evenement", F.to_date("event_ts"))
               # enrichissement : catégorie du produit et segment du client (petites tables -> diffusion)
               .join(F.broadcast(produits.select("product_id", "categorie")), "product_id", "left")
               .join(F.broadcast(clients.select("user_id", "segment", "ville")), "user_id", "left"))
    ecrire(valides, "silver", "interactions", partition="date_evenement")
    ecrire(quarantaine.drop("_u", "_client_connu", "_p", "_produit_connu"), "quarantaine", "interactions")
    q = compter_motifs(quarantaine)
    it_ok = lire(spark, "silver", "interactions")
    rapport["interactions"] = {"bronze": n_bronze, "doublons_retires": n_bronze - n_dedup, "rejets": q,
                               "silver": n_dedup - sum(q.values()),
                               "tardifs_marques": it_ok.filter("est_tardif").count(),
                               "injectes": {"doublons": resume["injectes"]["doublons"]["interactions"],
                                            "invalides": resume["injectes"]["invalides"]["interactions"],
                                            "tardifs": resume["injectes"]["tardifs_interactions"]}}

    # ---------------------------------------------------------------- rapport
    for t, r in rapport.items():
        n_rejets = sum(r["rejets"].values())
        print(f"\n{t}: bronze {r['bronze']}  doublons retirés {r['doublons_retires']} "
              f"(injectés {r['injectes']['doublons']})  rejetés {n_rejets} (injectés {r['injectes']['invalides']})"
              f"  -> silver {r['silver']}")
        for m, n in sorted(r["rejets"].items(), key=lambda x: -x[1]):
            print(f"     {n:>7}  {m}")
        for k in ("montant_incoherent", "rattaches_a_une_commande_en_quarantaine", "tardifs_marques"):
            if k in r:
                print(f"     {k} : {r[k]}" + (f" (injectés {r['injectes']['tardifs']})" if k == "tardifs_marques" else ""))
    j.noter("rapport_qualite", rapport)
    j.noter("duree_totale_s", round(time.time() - t0, 2))
    print(f"\nSilver terminé en {time.time() - t0:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
