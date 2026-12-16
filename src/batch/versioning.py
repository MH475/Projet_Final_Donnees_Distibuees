# Projet final -- Malo Hery
"""Démonstration du versioning Delta Lake (mission 3) : historique, lecture d'une version antérieure,
retour arrière (RESTORE) et contrôle du schéma.

    python -m src.batch.versioning

Scénario : un « mauvais » lot de la couche Gold recalcule le CA journalier depuis Bronze, sans
déduplication ni contrôle de qualité (paiements réémis et invalides comptés). On le détecte en comparant
avec la version précédente, puis on revient à la bonne version sans rien recalculer.
"""
import time

from pyspark.sql import functions as F

from src.commun.config import FORMAT, Journal, chemin, lire, session, titre


def historique(spark, c, n=6):
    h = spark.sql(f"DESCRIBE HISTORY delta.`{c}`").select("version", "timestamp", "operation",
                                                           "operationParameters", "operationMetrics")
    h = h.withColumn("lignes_ecrites", F.col("operationMetrics")["numOutputRows"]).drop("operationMetrics")
    h.orderBy(F.desc("version")).show(n, truncate=60)
    return [r.asDict() for r in h.orderBy(F.desc("version")).limit(n).collect()]


def main():
    if FORMAT != "delta":
        raise SystemExit("Cette démonstration a besoin de Delta Lake (PROJET_FORMAT=delta).")
    spark = session("versioning")
    j = Journal("versioning")
    c = chemin("gold", "kpi_ventes_jour")

    titre("1. Historique de gold/kpi_ventes_jour avant la démonstration")
    j.noter("historique_avant", historique(spark, c))
    v_bonne = spark.sql(f"DESCRIBE HISTORY delta.`{c}`").agg(F.max("version")).first()[0]
    bonne = lire(spark, "gold", "kpi_ventes_jour")
    ca_bon = bonne.agg(F.round(F.sum("chiffre_affaires"), 2)).first()[0]
    print(f"Version courante (bonne) : v{v_bonne}, CA total = {ca_bon:,.2f} €".replace(",", " "))

    titre("2. Un mauvais lot : CA recalculé depuis Bronze, sans déduplication ni qualité")
    b_cmd = lire(spark, "bronze", "commandes")
    b_pay = lire(spark, "bronze", "paiements")
    mauvais = (b_cmd.filter("statut = 'payee'")
               .join(b_pay.filter("statut = 'valide'").select("order_id", "payment_id"), "order_id")
               .withColumn("date", F.to_date("date_commande"))
               .filter("date IS NOT NULL")
               .groupBy("date")
               .agg(F.round(F.sum(F.col("montant").cast("double")), 2).alias("chiffre_affaires"),
                    F.count("order_id").alias("nb_commandes"),
                    F.countDistinct("user_id").alias("nb_clients"))
               .withColumn("panier_moyen", F.round(F.col("chiffre_affaires") / F.col("nb_commandes"), 2)))
    mauvais.write.format("delta").mode("overwrite").save(c)
    v_mauvaise = v_bonne + 1
    ca_mauvais = lire(spark, "gold", "kpi_ventes_jour").agg(F.round(F.sum("chiffre_affaires"), 2)).first()[0]
    print(f"Version v{v_mauvaise} écrite : CA total = {ca_mauvais:,.2f} € (écart {ca_mauvais - ca_bon:+,.2f} €)"
          .replace(",", " "))

    titre(f"3. Lecture d'une version antérieure : v{v_bonne} contre v{v_mauvaise}")
    avant = spark.read.format("delta").option("versionAsOf", v_bonne).load(c) \
        .select("date", F.col("chiffre_affaires").alias("ca_v_bonne"), F.col("nb_commandes").alias("cmd_v_bonne"))
    apres = spark.read.format("delta").option("versionAsOf", v_mauvaise).load(c) \
        .select("date", F.col("chiffre_affaires").alias("ca_v_mauvaise"),
                F.col("nb_commandes").alias("cmd_v_mauvaise"))
    comp = avant.join(apres, "date").withColumn("ecart", F.round(F.col("ca_v_mauvaise") - F.col("ca_v_bonne"), 2))
    comp.orderBy(F.desc("ecart")).show(5)
    j.noter("comparaison", {"version_bonne": v_bonne, "version_mauvaise": v_mauvaise,
                            "ca_bon": ca_bon, "ca_mauvais": ca_mauvais,
                            "jours_differents": comp.filter("ecart <> 0").count()})

    titre(f"4. Retour arrière : RESTORE TABLE ... TO VERSION AS OF {v_bonne}")
    t = time.time()
    spark.sql(f"RESTORE TABLE delta.`{c}` TO VERSION AS OF {v_bonne}")
    duree = round(time.time() - t, 2)
    ca_restaure = lire(spark, "gold", "kpi_ventes_jour").agg(F.round(F.sum("chiffre_affaires"), 2)).first()[0]
    identiques = (lire(spark, "gold", "kpi_ventes_jour").exceptAll(
        spark.read.format("delta").option("versionAsOf", v_bonne).load(c)).count() == 0)
    print(f"Restauré en {duree} s : CA total = {ca_restaure:,.2f} € ; identique à v{v_bonne} : {identiques}"
          .replace(",", " "))
    j.noter("restore", {"duree_s": duree, "ca": ca_restaure, "identique": identiques})
    j.noter("historique_apres", historique(spark, c))

    titre("5. Contrôle du schéma : Delta refuse d'ajouter des lignes au mauvais format")
    faux = spark.createDataFrame([("2026-12-01", "beaucoup")], ["date", "chiffre_affaires"])
    try:
        faux.write.format("delta").mode("append").save(c)
        print("Écriture acceptée (inattendu)")
        j.noter("schema_enforcement", "accepté")
    except Exception as e:
        msg = str(e).split("\n")[0][:200]
        print(f"Écriture refusée : {msg}")
        j.noter("schema_enforcement", msg)

    titre("6. Rejeu : chaque exécution de Bronze est une version, relisible tant qu'elle n'est pas nettoyée")
    for table in ("interactions", "paiements"):
        hb = spark.sql(f"DESCRIBE HISTORY delta.`{chemin('bronze', table)}`")
        print(f"bronze/{table} : {hb.count()} version(s)")
        hb.select("version", "timestamp", "operation").orderBy(F.desc("version")).show(3, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
