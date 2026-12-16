# Projet final -- Malo Hery
"""Configuration commune : session Spark, chemins du lakehouse, format des tables, journal des mesures.

Toutes les tables du lakehouse sont des tables Delta Lake (format versionné). Pour un test rapide sans
accès à Maven (pas de téléchargement des paquets Delta), PROJET_FORMAT=parquet bascule en Parquet simple :
le versioning n'est alors plus disponible.
"""
import json
import os
import platform
import time
from contextlib import contextmanager
from datetime import datetime, timezone

RACINE = os.environ.get("PROJET_RACINE", os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
FORMAT = os.environ.get("PROJET_FORMAT", "delta")
# Les données générées et le lakehouse sont sous data/ : dans Docker, ce dossier est un volume nommé
# (système de fichiers Linux, bien plus rapide que le dossier Windows monté), jamais versionné.
DATA = os.path.join(RACINE, "data")
LAKEHOUSE = os.path.join(RACINE, os.environ.get("PROJET_LAKEHOUSE", "data/lakehouse"))
CHECKPOINTS = os.path.join(RACINE, os.environ.get("PROJET_CHECKPOINTS", "data/checkpoints"))
PREUVES = os.path.join(RACINE, "preuves")

VERSIONS = {
    "delta": "io.delta:delta-spark_2.12:3.2.1",
    "kafka": "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    "cassandra": "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1",
    "postgres": "org.postgresql:postgresql:42.7.4",
}


def chemin(couche, table):
    """Chemin d'une table du lakehouse : bronze, silver, gold, quarantaine."""
    return os.path.join(LAKEHOUSE, couche, table)


def session(nom, paquets=(), conf=None, memoire="4g"):
    """Session Spark locale (local[*]) avec Delta Lake et les connecteurs demandés.

    paquets : parmi "kafka", "cassandra", "postgres" (Delta est toujours ajouté si FORMAT=delta).
    """
    from pyspark.sql import SparkSession
    liste = [VERSIONS[p] for p in paquets]
    b = (SparkSession.builder.appName(nom)
         .config("spark.driver.memory", memoire)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", os.environ.get("PROJET_SHUFFLE", "24"))
         .config("spark.ui.showConsoleProgress", "false"))
    if FORMAT == "delta":
        liste.append(VERSIONS["delta"])
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
              .config("spark.databricks.delta.retentionDurationCheck.enabled", "false"))
    if liste:
        b = b.config("spark.jars.packages", ",".join(liste))
    for k, v in (conf or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def ecrire(df, couche, table, mode="overwrite", partition=None, options=None):
    """Écrit une table du lakehouse (Delta par défaut) et renvoie son chemin."""
    c = chemin(couche, table)
    w = df.write.format(FORMAT).mode(mode)
    if FORMAT == "delta" and mode == "overwrite":
        w = w.option("overwriteSchema", "true")
    if partition:
        w = w.partitionBy(*([partition] if isinstance(partition, str) else partition))
    for k, v in (options or {}).items():
        w = w.option(k, v)
    w.save(c)
    return c


def lire(spark, couche, table, version=None):
    r = spark.read.format(FORMAT)
    if version is not None and FORMAT == "delta":
        r = r.option("versionAsOf", version)
    return r.load(chemin(couche, table))


def machine():
    """Description de la machine, à joindre à chaque mesure (le sujet l'exige)."""
    info = {"os": platform.platform(), "python": platform.python_version(), "coeurs": os.cpu_count()}
    try:
        with open("/proc/meminfo") as f:
            info["memoire_go"] = round(int(f.readline().split()[1]) / 2**20, 1)
    except OSError:
        pass
    return info


class Journal:
    """Accumule des mesures et les écrit dans preuves/metriques/<nom>.json (sans écraser les essais passés)."""

    def __init__(self, nom):
        self.nom = nom
        self.fichier = os.path.join(PREUVES, "metriques", f"{nom}.json")
        os.makedirs(os.path.dirname(self.fichier), exist_ok=True)
        try:
            with open(self.fichier, encoding="utf-8") as f:
                self.data = json.load(f)
        except (OSError, ValueError):
            self.data = {"essais": []}
        self.courant = {"debut": datetime.now(timezone.utc).isoformat(timespec="seconds"), "machine": machine(),
                        "format": FORMAT, "mesures": {}}
        self.data["essais"].append(self.courant)

    def noter(self, cle, valeur):
        self.courant["mesures"][cle] = valeur
        self.sauver()

    @contextmanager
    def chrono(self, cle):
        t = time.time()
        yield
        self.noter(cle, round(time.time() - t, 2))

    def sauver(self):
        with open(self.fichier, "w", encoding="utf-8") as f:
            json.dump(self.data, f, indent=2, ensure_ascii=False, default=str)


def titre(texte):
    print(f"\n{'=' * 78}\n {texte}\n{'=' * 78}", flush=True)
