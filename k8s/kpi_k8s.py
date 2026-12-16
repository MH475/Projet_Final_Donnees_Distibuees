# Projet final -- Malo Hery
"""Job Spark exécuté sur Kubernetes (mission 7) : popularité des produits sur des interactions synthétiques.

Les données sont fabriquées par Spark lui-même (spark.range), pour que le job ne dépende d'aucun volume :
N interactions, 10 000 produits, 40 % sur P00042 (le scénario skew), 4 types d'événements. Le calcul (agrégation
avec shuffle, puis classement) se répartit sur les executors, qui sont des pods créés par le driver.
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F

n = int(sys.argv[1]) if len(sys.argv) > 1 else 20_000_000
spark = SparkSession.builder.appName("kpi-k8s").getOrCreate()
t0 = time.time()
it = (spark.range(n, numPartitions=48)
      .withColumn("h", F.abs(F.xxhash64("id")))
      .withColumn("h2", F.abs(F.xxhash64("id", F.lit(7))))            # deuxième hachage, indépendant du premier
      .withColumn("product_id", F.when(F.col("h") % 10 < 4, F.lit("P00042"))
                  .otherwise(F.format_string("P%05d", (F.col("h") % 10000 + 1).cast("int"))))
      .withColumn("event_type", F.element_at(F.array(F.lit("view"), F.lit("view"), F.lit("view"), F.lit("add_to_cart"),
                                                     F.lit("purchase")), (F.col("h2") % 5 + 1).cast("int"))))
pop = (it.groupBy("product_id")
       .agg(F.count("*").alias("interactions"), F.sum((F.col("event_type") == "purchase").cast("int")).alias("achats"))
       .orderBy(F.desc("interactions")))
top = pop.limit(5).collect()
duree = time.time() - t0
executors = len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1
print(f"RESULTAT interactions={n} executors={executors} duree_calcul_s={duree:.1f}")
for r in top:
    print(f"RESULTAT top {r['product_id']} interactions={r['interactions']} achats={r['achats']}")
spark.stop()
