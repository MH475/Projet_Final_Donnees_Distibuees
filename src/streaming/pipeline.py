# Projet final -- Malo Hery
"""Mission 5 : pipeline continu Kafka -> Spark Structured Streaming -> Delta (Bronze, Silver, Gold).

    python -m src.streaming.pipeline --essai normal --duree 180

Quatre requêtes dans la même application :
  bronze_clicks, bronze_payments  copie brute des messages Kafka (clé, valeur, topic, partition, offset),
                                  + l'heure d'écriture (_ecrit_a) : rejouable, rien n'est filtré.
  clics_produit_minute            nombre de clics valides par produit sur une fenêtre fixe d'1 minute
  paiements_5min                  montant et nombre des paiements validés sur une fenêtre fixe de 5 minutes
Temps : le temps de l'ÉVÉNEMENT (event_ts), pas l'heure d'arrivée. Watermark : --retard (2 minutes par défaut) :
un événement plus vieux que (plus grand event_ts vu - retard) est écarté des fenêtres (compté dans
numRowsDroppedByWatermark) mais reste en Bronze, d'où un recalcul batch reste possible.
Déduplication : dropDuplicatesWithinWatermark sur event_id / payment_id (l'état est purgé avec le watermark).
Checkpoints : un dossier par requête (data/checkpoints/<essai>/...) ; les puits Delta sont idempotents (chaque
micro-lot est validé une seule fois dans le journal Delta) -> exactly-once de Kafka jusqu'aux tables.
Toutes les 10 s, lastProgress de chaque requête est ajouté à preuves/metriques/flux_<essai>.jsonl.
"""
import argparse
import json
import os
import threading
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F, types as T

from src.commun.config import CHECKPOINTS, DATA, FORMAT, LAKEHOUSE, PREUVES, session, titre

SCHEMA_CLIC = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("user_id", T.StringType()),
    T.StructField("product_id", T.StringType()), T.StructField("session_id", T.StringType()),
    T.StructField("event_type", T.StringType()), T.StructField("event_ts", T.StringType()),
    T.StructField("ts_envoi", T.StringType())])
SCHEMA_PAIEMENT = T.StructType([
    T.StructField("payment_id", T.StringType()), T.StructField("order_id", T.StringType()),
    T.StructField("montant", T.DoubleType()), T.StructField("statut", T.StringType()),
    T.StructField("event_ts", T.StringType()), T.StructField("ts_envoi", T.StringType())])


def lire_kafka(spark, topic, a):
    """Le flux d'un topic. Solution de secours sans Kafka : --source fichiers (JSONL du générateur)."""
    if a.source == "fichiers":
        return (spark.readStream.format("text").option("maxFilesPerTrigger", 50)
                .load(os.path.join(DATA, "flux", topic))
                .select(F.lit(None).cast("binary").alias("key"), F.col("value").cast("binary").alias("value"),
                        F.lit(topic).alias("topic"), F.lit(None).cast("int").alias("partition"),
                        F.lit(None).cast("long").alias("offset"), F.current_timestamp().alias("timestamp")))
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", a.kafka)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", a.max_par_lot)
            .option("failOnDataLoss", "false")
            .load())


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--essai", default="normal", help="nom de l'essai : sépare tables et checkpoints")
    p.add_argument("--duree", type=int, default=180, help="secondes avant arrêt propre (0 = sans fin)")
    p.add_argument("--retard", default="2 minutes", help="watermark : retard admissible")
    p.add_argument("--declencheur", default="5 seconds")
    p.add_argument("--max-par-lot", type=int, default=200000)
    p.add_argument("--kafka", default="kafka:9092")
    p.add_argument("--source", choices=["kafka", "fichiers"], default="kafka")
    a = p.parse_args()
    out = os.path.join(LAKEHOUSE, "flux", a.essai)
    chk = os.path.join(CHECKPOINTS, a.essai)
    journal = os.path.join(PREUVES, "metriques", f"flux_{a.essai}.jsonl")
    os.makedirs(os.path.dirname(journal), exist_ok=True)
    spark = session(f"flux_{a.essai}", paquets=("kafka",) if a.source == "kafka" else (),
                    conf={"spark.sql.shuffle.partitions": "6"})
    titre(f"Streaming, essai « {a.essai} » : watermark {a.retard}, déclencheur {a.declencheur}")

    # ------------------------------------------------------------------ Bronze : messages bruts
    def bronze(topic):
        brut = lire_kafka(spark, topic, a).select(
            F.col("key").cast("string").alias("cle"), F.col("value").cast("string").alias("valeur"),
            "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"))
        return (brut.withColumn("_ecrit_a", F.current_timestamp())
                .writeStream.format(FORMAT).outputMode("append").queryName(f"bronze_{topic}")
                .option("checkpointLocation", f"{chk}/bronze_{topic}")
                .trigger(processingTime=a.declencheur).start(f"{out}/bronze_{topic}"))

    q_bc = bronze("clicks")
    q_bp = bronze("payments")

    # ------------------------------------------------------------------ clics par produit et par minute
    clics = (lire_kafka(spark, "clicks", a)
             .select(F.from_json(F.col("value").cast("string"), SCHEMA_CLIC).alias("c")).select("c.*")
             .withColumn("event_ts", F.to_timestamp("event_ts"))
             .filter("event_id IS NOT NULL AND user_id IS NOT NULL AND product_id IS NOT NULL "
                     "AND event_ts IS NOT NULL")                          # invalides : restent en Bronze seulement
             .withWatermark("event_ts", a.retard)
             .dropDuplicatesWithinWatermark(["event_id"]))
    q_cm = (clics.groupBy(F.window("event_ts", "1 minute"), "product_id")
            .agg(F.count("*").alias("nb_clics"),
                 F.sum((F.col("event_type") == "purchase").cast("int")).alias("nb_achats"))
            .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"), "product_id",
                    "nb_clics", "nb_achats", F.current_timestamp().alias("ecrit_a"))
            .writeStream.format(FORMAT).outputMode("append").queryName("clics_produit_minute")
            .option("checkpointLocation", f"{chk}/clics_produit_minute")
            .trigger(processingTime=a.declencheur).start(f"{out}/gold_clics_produit_minute"))

    # ------------------------------------------------------------------ paiements validés sur 5 minutes
    pay = (lire_kafka(spark, "payments", a)
           .select(F.from_json(F.col("value").cast("string"), SCHEMA_PAIEMENT).alias("p")).select("p.*")
           .withColumn("event_ts", F.to_timestamp("event_ts"))
           .filter("payment_id IS NOT NULL AND event_ts IS NOT NULL")
           .withWatermark("event_ts", a.retard)
           .dropDuplicatesWithinWatermark(["payment_id"]))
    q_p5 = (pay.filter("statut = 'valide'")
            .groupBy(F.window("event_ts", "5 minutes"))
            .agg(F.count("*").alias("nb_paiements"), F.round(F.sum("montant"), 2).alias("montant_valide"))
            .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"), "nb_paiements",
                    "montant_valide", F.current_timestamp().alias("ecrit_a"))
            .writeStream.format(FORMAT).outputMode("append").queryName("paiements_5min")
            .option("checkpointLocation", f"{chk}/paiements_5min")
            .trigger(processingTime=a.declencheur).start(f"{out}/gold_paiements_5min"))

    requetes = [q_bc, q_bp, q_cm, q_p5]
    print("Requêtes démarrées :", ", ".join(q.name for q in requetes))
    print("Spark UI : http://localhost:4040 (onglet Structured Streaming)", flush=True)

    # ------------------------------------------------------------------ suivi : lastProgress toutes les 10 s
    arret = threading.Event()

    def suivre():
        while not arret.wait(10):
            with open(journal, "a", encoding="utf-8") as f:
                for q in requetes:
                    lp = q.lastProgress
                    if not lp:
                        continue
                    src = (lp.get("sources") or [{}])[0]
                    etat = (lp.get("stateOperators") or [{}])
                    ligne = {"t": datetime.now(timezone.utc).isoformat(timespec="seconds"), "requete": q.name,
                             "batchId": lp.get("batchId"), "numInputRows": lp.get("numInputRows"),
                             "inputRowsPerSecond": lp.get("inputRowsPerSecond"),
                             "processedRowsPerSecond": lp.get("processedRowsPerSecond"),
                             "triggerExecution_ms": lp.get("durationMs", {}).get("triggerExecution"),
                             "retard_offsets_max": (src.get("metrics") or {}).get("maxOffsetsBehindLatest"),
                             "watermark": lp.get("eventTime", {}).get("watermark"),
                             "etat_lignes": sum(e.get("numRowsTotal", 0) for e in etat),
                             "ecartes_watermark": sum(e.get("numRowsDroppedByWatermark", 0) for e in etat)}
                    f.write(json.dumps(ligne) + "\n")
                    print(f"  {ligne['t'][11:]} {q.name:22s} lot {ligne['batchId']:>4}  "
                          f"{ligne['numInputRows'] or 0:>7} lignes  entrée {ligne['inputRowsPerSecond'] or 0:>8.0f}/s  "
                          f"traité {ligne['processedRowsPerSecond'] or 0:>8.0f}/s  retard {ligne['retard_offsets_max']}  "
                          f"écartés {ligne['ecartes_watermark']}", flush=True)

    threading.Thread(target=suivre, daemon=True).start()
    try:
        if a.duree:
            time.sleep(a.duree)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    arret.set()
    for q in requetes:
        q.stop()
    print("Requêtes arrêtées proprement.")
    spark.stop()


if __name__ == "__main__":
    main()
