# Projet final -- Malo Hery
"""Mission 6 (bonus) : récupération historique sans fuite, contrôle des valeurs, service en ligne.

    ~/feast/bin/python -m src.feast.feast_demo            (dans le conteneur, avec l'environnement Feast)

1. Historique : get_historical_features pour des couples (client, instant) choisis autour de minuit : la
   jointure à date ne renvoie que des instantanés antérieurs ou égaux à l'instant demandé.
2. Contrôle : la dépense sur 30 jours servie par Feast est recalculée à la main depuis Silver (Delta, lu avec
   deltalake) en appliquant les mêmes règles (commandes payées, paiement validé, fenêtre qui s'arrête la veille).
3. TTL : 3 jours après le dernier instantané, Feast renvoie null.
4. En ligne : materialize, puis get_online_features (dernière valeur connue, en quelques millisecondes).
"""
import json
import os
import time
import warnings

import pandas as pd
from deltalake import DeltaTable
from feast import FeatureStore

warnings.filterwarnings("ignore")
pd.set_option("display.width", 160)
pd.set_option("display.max_columns", 12)
RACINE = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
LAKEHOUSE = os.path.join(RACINE, "data", "lakehouse")
CLIENT = ["features_client:user_clicks_24h", "features_client:user_orders_7d",
          "features_client:user_total_spend_30d", "features_client:user_avg_order_30d"]
PRODUIT = ["features_produit:product_popularity_24h", "features_produit:product_units_sold_7d"]
res = {}


def titre(t):
    print(f"\n{'=' * 78}\n {t}\n{'=' * 78}", flush=True)


store = FeatureStore(repo_path=os.path.join(RACINE, "src", "feast", "depot"))
fc = pd.read_parquet(os.path.join(RACINE, "data", "feast", "features_client.parquet"))
# un client actif : le plus de commandes sur 7 jours au 15 novembre
mi = fc[fc.event_timestamp == fc.event_timestamp.sort_values().unique()[14]]
client = mi.sort_values(["user_orders_7d", "user_total_spend_30d"], ascending=False).iloc[0]["user_id"]

titre(f"1. Historique sans fuite : client {client}")
instants = pd.to_datetime(["2026-11-10 09:00", "2026-11-10 23:59", "2026-11-11 00:00", "2026-11-25 15:30"], utc=True)
entites = pd.DataFrame({"user_id": [client] * 4, "event_timestamp": instants})
t = time.time()
hist = store.get_historical_features(entity_df=entites, features=CLIENT).to_df().sort_values("event_timestamp")
print(hist.to_string(index=False))
print(f"({time.time() - t:.1f} s)")
brut = fc[(fc.user_id == client) & (fc.event_timestamp >= pd.Timestamp("2026-11-09", tz="UTC"))
         & (fc.event_timestamp <= pd.Timestamp("2026-11-12", tz="UTC"))]
print("\nInstantanés bruts écrits par Spark pour ce client :")
print(brut.sort_values("event_timestamp").to_string(index=False))
res["historique"] = {"client": client, "lignes": json.loads(hist.to_json(orient="records", date_format="iso"))}

titre("2. Contrôle : dépense sur 30 jours au 25/11 15:30, recalculée à la main depuis Silver")


def silver(table, colonnes):
    """Lecture d'une table Silver (Delta ; Parquet simple si PROJET_FORMAT=parquet)."""
    chemin = os.path.join(LAKEHOUSE, "silver", table)
    try:
        return DeltaTable(chemin).to_pandas(columns=colonnes)
    except Exception:
        return pd.read_parquet(chemin, columns=colonnes)


cmd = silver("commandes", ["order_id", "user_id", "montant", "statut", "date_commande"])
pay = silver("paiements", ["order_id", "statut"])
ok = cmd[(cmd.user_id == client) & (cmd.statut == "payee")].merge(pay[pay.statut == "valide"][["order_id"]],
                                                                    on="order_id")
d = pd.to_datetime(ok.date_commande).dt.date
fen = ok[(d >= pd.Timestamp("2026-10-26").date()) & (d <= pd.Timestamp("2026-11-24").date())]   # 30 jours jusqu'à la veille
a_la_main = round(fen.montant.sum(), 2)
feast_val = float(hist[hist.event_timestamp == instants[3]]["user_total_spend_30d"].iloc[0])
print(f"À la main : {a_la_main} € ({len(fen)} commandes du 26/10 au 24/11)   Feast : {feast_val} €   "
      f"égaux : {abs(a_la_main - feast_val) < 0.01}")
le_jour = ok[d == pd.Timestamp("2026-11-25").date()]
print(f"Commandes du client le 25/11 même (exclues, connues seulement le soir) : {len(le_jour)}")
res["controle"] = {"a_la_main": a_la_main, "feast": feast_val, "commandes": len(fen), "egaux": abs(a_la_main - feast_val) < 0.01}

titre("3. TTL de 2 jours : interrogation après le dernier instantané (01/12 00:00)")
apres = pd.to_datetime(["2026-12-01 00:00", "2026-12-02 23:59", "2026-12-03 00:01", "2026-12-04 00:00"], utc=True)
ttl = store.get_historical_features(entity_df=pd.DataFrame({"user_id": [client] * 4, "event_timestamp": apres}),
                                    features=CLIENT).to_df().sort_values("event_timestamp")
print(ttl.to_string(index=False))
res["ttl"] = json.loads(ttl.to_json(orient="records", date_format="iso"))

titre("Produits : popularité, historique")
fp = pd.read_parquet(os.path.join(RACINE, "data", "feast", "features_produit.parquet"))
top = fp[fp.event_timestamp == fp.event_timestamp.max()].sort_values("product_popularity_24h").iloc[-2:]["product_id"]
ep = pd.DataFrame({"product_id": list(top) * 2,
                   "event_timestamp": pd.to_datetime(["2026-11-15 12:00"] * 2 + ["2026-11-30 12:00"] * 2, utc=True)})
print(store.get_historical_features(entity_df=ep, features=PRODUIT).to_df().to_string(index=False))

titre("4. En ligne : materialize puis lecture par clé")
t = time.time()
store.materialize(start_date=pd.Timestamp("2026-11-01", tz="UTC").to_pydatetime(),
                  end_date=pd.Timestamp("2026-12-02", tz="UTC").to_pydatetime())
duree_mat = time.time() - t
t = time.time()
en_ligne = store.get_online_features(features=CLIENT, entity_rows=[{"user_id": client}, {"user_id": "U000042"}]).to_df()
lat_ms = (time.time() - t) * 1000
print(en_ligne.to_string(index=False))
print(f"materialize : {duree_mat:.1f} s ; lecture en ligne de 2 clients : {lat_ms:.1f} ms")
res["en_ligne"] = {"materialize_s": round(duree_mat, 1), "lecture_ms": round(lat_ms, 1),
                   "valeurs": json.loads(en_ligne.to_json(orient="records"))}
os.makedirs(os.path.join(RACINE, "preuves", "metriques"), exist_ok=True)
with open(os.path.join(RACINE, "preuves", "metriques", "feast.json"), "w", encoding="utf-8") as f:
    json.dump(res, f, indent=2, ensure_ascii=False, default=str)
