# Projet final -- Malo Hery
"""Couche Gold : modèle en étoile et indicateurs métier.

    python -m src.batch.gold

Dimensions : dim_client, dim_produit, dim_date
Faits      : fait_ventes (grain : une ligne de commande d'une commande payée ET d'un paiement validé)
             fait_interactions_jour (grain : produit x jour x type d'événement)
Indicateurs (les trois exigés, plus un) :
  kpi_ventes_jour         chiffre d'affaires des commandes payées et nombre de commandes, par jour
  kpi_popularite_produit  vues, paniers, achats, quantités et CA par produit, avec son rang
  kpi_categorie_mois      CA et conversion par catégorie et par mois
Le CA est calculé sur les paiements dédupliqués de Silver (un paiement réémis ne compte qu'une fois) ; le
calcul « naïf » sur Bronze est gardé à côté, pour mesurer l'écart que la déduplication évite.
Les plans d'exécution (explain formatted) sont écrits dans preuves/plans/.
"""
import os
import time

from pyspark.sql import Window, functions as F

from src.commun.config import PREUVES, Journal, ecrire, lire, session, titre
from src.commun.mesures_spark import Mesureur


def plan(m, df, nom):
    os.makedirs(os.path.join(PREUVES, "plans"), exist_ok=True)
    with open(os.path.join(PREUVES, "plans", f"gold_{nom}.txt"), "w", encoding="utf-8") as f:
        f.write(m.plan(df, "formatted"))


def main():
    spark = session("gold")
    m = Mesureur(spark, "GOLD")
    j = Journal("gold")
    titre("Gold : dimensions, faits et indicateurs")
    t0 = time.time()

    clients = lire(spark, "silver", "clients")
    produits = lire(spark, "silver", "produits")
    commandes = lire(spark, "silver", "commandes")
    lignes = lire(spark, "silver", "lignes_commande")
    paiements = lire(spark, "silver", "paiements")
    interactions = lire(spark, "silver", "interactions")

    # ---------------------------------------------------------------- dimensions
    ecrire(clients.withColumn("anciennete_jours", F.datediff(F.lit("2026-12-01"), "date_inscription")),
           "gold", "dim_client")
    ecrire(produits.withColumn("tranche_prix", F.when(F.col("prix") < 20, "<20")
                               .when(F.col("prix") < 100, "20-100").otherwise(">=100")), "gold", "dim_produit")
    dates = spark.sql("SELECT explode(sequence(to_date('2026-10-01'), to_date('2026-11-30'), interval 1 day)) AS date")
    ecrire(dates.select("date", F.date_format("date", "EEEE").alias("jour_semaine"),
                        F.weekofyear("date").alias("semaine"), F.date_format("date", "yyyy-MM").alias("mois"),
                        F.dayofweek("date").isin(1, 7).alias("week_end")), "gold", "dim_date")

    # ---------------------------------------------------------------- fait_ventes
    payees = commandes.filter("statut = 'payee'").select("order_id", "user_id", "date_commande")
    pay_valides = (paiements.filter("statut = 'valide' AND commande_valide")
                   .select("order_id", "payment_id", "moyen", "date_paiement"))
    ventes = (lignes.join(payees, "order_id").join(pay_valides, "order_id")
              .withColumn("montant_ligne", F.round(F.col("quantite") * F.col("prix_unitaire"), 2))
              .withColumn("date", F.to_date("date_commande"))
              .withColumn("mois", F.date_format("date_commande", "yyyy-MM")))
    with m.mesure("fait_ventes", ventes, afficher=False):
        ecrire(ventes, "gold", "fait_ventes", partition="mois")
    plan(m, ventes, "fait_ventes")
    ventes = lire(spark, "gold", "fait_ventes")

    # ---------------------------------------------------------------- indicateur 1 et 2 : CA et commandes par jour
    kpi_jour = (ventes.groupBy("date")
                .agg(F.round(F.sum("montant_ligne"), 2).alias("chiffre_affaires"),
                     F.countDistinct("order_id").alias("nb_commandes"),
                     F.countDistinct("user_id").alias("nb_clients"))
                .withColumn("panier_moyen", F.round(F.col("chiffre_affaires") / F.col("nb_commandes"), 2))
                .orderBy("date"))
    with m.mesure("kpi_ventes_jour", kpi_jour, afficher=False):
        ecrire(kpi_jour, "gold", "kpi_ventes_jour")
    plan(m, kpi_jour, "kpi_ventes_jour")

    # ---------------------------------------------------------------- fait_interactions_jour
    fij = interactions.groupBy("date_evenement", "product_id", "event_type").agg(F.count("*").alias("nb"))
    with m.mesure("fait_interactions_jour", fij, afficher=False):
        ecrire(fij, "gold", "fait_interactions_jour", partition="date_evenement")

    # ---------------------------------------------------------------- indicateur 3 : popularité des produits
    inter_p = (interactions.groupBy("product_id")
               .agg(F.sum((F.col("event_type") == "view").cast("int")).alias("vues"),
                    F.sum((F.col("event_type") == "add_to_cart").cast("int")).alias("ajouts_panier"),
                    F.sum((F.col("event_type") == "purchase").cast("int")).alias("evenements_achat")))
    ventes_p = ventes.groupBy("product_id").agg(F.countDistinct("order_id").alias("commandes"),
                                                F.sum("quantite").alias("quantite_vendue"),
                                                F.round(F.sum("montant_ligne"), 2).alias("chiffre_affaires"))
    pop = (produits.select("product_id", "categorie", "prix")
           .join(inter_p, "product_id", "left").join(ventes_p, "product_id", "left").fillna(0)
           .withColumn("taux_conversion", F.round(F.col("commandes") / F.greatest(F.col("vues"), F.lit(1)), 4))
           .withColumn("score_popularite", F.col("vues") + 5 * F.col("ajouts_panier") + 20 * F.col("commandes"))
           .withColumn("rang", F.row_number().over(Window.orderBy(F.desc("score_popularite"), "product_id"))))
    with m.mesure("kpi_popularite_produit", pop, afficher=False):
        ecrire(pop, "gold", "kpi_popularite_produit")
    plan(m, pop, "kpi_popularite_produit")

    # ---------------------------------------------------------------- indicateur 4 : catégorie x mois
    cat = (ventes.join(F.broadcast(produits.select("product_id", "categorie")), "product_id")
           .groupBy("mois", "categorie")
           .agg(F.round(F.sum("montant_ligne"), 2).alias("chiffre_affaires"),
                F.countDistinct("order_id").alias("nb_commandes")))
    ecrire(cat, "gold", "kpi_categorie_mois")

    # ---------------------------------------------------------------- contrôle : CA dédupliqué contre CA naïf
    ca_gold = ventes.agg(F.sum("montant_ligne")).first()[0]
    ca_cmd = lire(spark, "silver", "commandes").filter("statut='payee'").join(pay_valides, "order_id") \
        .agg(F.sum("montant")).first()[0]
    b_pay = lire(spark, "bronze", "paiements").filter("statut = 'valide'")
    ca_naif = b_pay.agg(F.sum(F.col("montant").cast("double"))).first()[0]
    n_naif, n_dedup = b_pay.count(), b_pay.dropDuplicates(["payment_id"]).count()
    controle = {"ca_gold_lignes": round(ca_gold, 2), "ca_gold_commandes": round(ca_cmd, 2),
                "ca_naif_bronze_paiements_valides": round(ca_naif, 2),
                "paiements_valides_bronze": n_naif, "paiements_valides_distincts": n_dedup,
                "ecart_naif_moins_gold": round(ca_naif - ca_gold, 2)}
    titre("Contrôle du chiffre d'affaires")
    for k, v in controle.items():
        print(f"  {k:40s} {v:>18,}".replace(",", " "))
    j.noter("controle_ca", controle)

    titre("Aperçu des indicateurs")
    lire(spark, "gold", "kpi_ventes_jour").orderBy("date").show(5)
    lire(spark, "gold", "kpi_popularite_produit").orderBy("rang").show(5)
    lire(spark, "gold", "kpi_categorie_mois").orderBy("mois", F.desc("chiffre_affaires")).show(8)
    j.noter("spark_ui", {k: {kk: v[kk] for kk in ("duree_s", "stages", "tasks_par_stage", "shuffle_ecrit_octets",
                                                    "jointures", "exchanges")} for k, v in m.resultats.items()})
    j.noter("duree_totale_s", round(time.time() - t0, 2))
    print(f"Gold terminé en {time.time() - t0:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
