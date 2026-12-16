# Projet final -- Malo Hery
"""Déclarations Feast : entités, sources et vues de variables (Feature Views)."""
from datetime import timedelta

from feast import Entity, FeatureView, Field, FileSource
from feast.types import Float64, Int64

client = Entity(name="client", join_keys=["user_id"], description="Un client de la plateforme")
produit = Entity(name="produit", join_keys=["product_id"], description="Un produit du catalogue")

source_client = FileSource(
    name="features_client_spark",
    path="../../../data/feast/features_client.parquet",
    timestamp_field="event_timestamp",
)
source_produit = FileSource(
    name="features_produit_spark",
    path="../../../data/feast/features_produit.parquet",
    timestamp_field="event_timestamp",
)

features_client = FeatureView(
    name="features_client",
    entities=[client],
    ttl=timedelta(days=2),          # au-delà de 2 jours sans instantané, la valeur est jugée périmée (null)
    schema=[
        Field(name="user_clicks_24h", dtype=Int64),
        Field(name="user_orders_7d", dtype=Int64),
        Field(name="user_total_spend_30d", dtype=Float64),
        Field(name="user_avg_order_30d", dtype=Float64),
    ],
    source=source_client,
    online=True,
)

features_produit = FeatureView(
    name="features_produit",
    entities=[produit],
    ttl=timedelta(days=2),
    schema=[
        Field(name="product_popularity_24h", dtype=Int64),
        Field(name="product_units_sold_7d", dtype=Int64),
    ],
    source=source_produit,
    online=True,
)
