# Real-Time E-Commerce Data Platform

**Auteur :** Malo Hery · M2 Big Data & IA · Données distribuées · Sup de Vinci Nantes
**Dernière mise à jour :** 16/12/2026

---

## 1. En bref

La plateforme collecte, stocke, transforme et exploite les données d'un site e-commerce fictif (clics, commandes, paiements), en batch et en continu.
Elle s'appuie sur Kafka, Cassandra, CockroachDB (3 nœuds), Spark 3.5 (batch et Structured Streaming), Delta Lake et Feast, le tout dans Docker Compose ; le job Spark est aussi lancé sur Kubernetes.
Le lakehouse Bronze/Silver/Gold, son versioning et les benchmarks Spark ont tourné aux volumes cibles (échelle 1). Cassandra et CockroachDB sont alimentées depuis Silver, interrogées, et la transaction métier avec rollback est démontrée. Le streaming Kafka → Spark → Delta a tourné à 100 et 1 000 messages/s, avec anomalies, et a repris sans perte ni doublon après un `kill -9` du driver. CockroachDB a perdu 1 puis 2 nœuds sous charge sans perdre une transaction. Feast et Kubernetes ont leur code et leur script prêts, mais n'ont pas encore été exécutés sur la machine de référence.

| Mission | État | Où le trouver |
|---|---|---|
| 1. Architecture | ✅ | `docs/architecture.md`, `docs/img/architecture.png` |
| 2. Stockage (Cassandra, CockroachDB) | ✅ chargement, requêtes, point chaud, transaction et rollback prouvés (`preuves/logs/mission2_*.log`) | `cql/`, `sql/`, `src/bases/` |
| 3. Lakehouse Bronze / Silver / Gold | ✅ échelle 1, versioning et `RESTORE` prouvés | `src/batch/` |
| 4. Spark batch | ✅ jointures et skew mesurés (3 essais) ; scalabilité : 1 essai par volume pour l'instant | `src/batch/gold.py`, `benchmarks/` |
| 5. Kafka et streaming | ✅ essais à 100/s, 1 000/s, scénario mix, reprise après panne (`preuves/logs/mission5_*.log`, `mission7_reprise.log`) | `src/streaming/` |
| 6. Feast (bonus) | 🟡 testé localement à petite échelle ; pas encore exécuté sur la machine de référence | `src/feast/` |
| 7. Déploiement et résilience | 🟡 Compose ✅ ; reprise du streaming ✅ ; panne de nœuds CockroachDB ✅ ; Kubernetes prêt, non exécuté | `docker-compose.yml`, `k8s/`, `scripts/mission7_*.ps1` |

✅ fait et prouvé · 🟡 partiel (ce qui manque est indiqué) · ❌ non fait.

**Rapport technique :** [rapport/rapport.pdf](rapport/rapport.pdf) (version de travail ; Kubernetes et Feast à compléter).

## 2. Prérequis

| Élément | Version utilisée |
|---|---|
| Machine | PC Windows 11 « msi », 12 cœurs logiques, 16 Gio de mémoire (7,4 Gio alloués à Docker), moteur WSL2 |
| Docker / Docker Compose | Docker Desktop 4.48.0 (moteur 28.5.1) / Compose v2.40.0 (détail : `preuves/logs/environnement.log`) |
| Python | 3.11.10 (dans le conteneur `pf-spark`) |
| Spark | 3.5.3 (image `quay.io/jupyter/pyspark-notebook:spark-3.5.3`), Delta Lake 3.2.1 |
| Kafka / Cassandra / CockroachDB | 3.8.0 (KRaft) / 5.0 / v26.2 |
| Kubernetes local (facultatif) | Kubernetes intégré à Docker Desktop (kubeadm, 1 nœud, v1.34.1) |
| Feast (bonus) | dans un venv `~/feast` du conteneur `pf-spark` |

Rien d'autre à installer sur la machine hôte : Python, Java, Spark, les connecteurs et les pilotes sont dans le conteneur `pf-spark`. Au premier lancement, Spark télécharge ses paquets depuis Maven Central (Delta, Kafka, Cassandra, PostgreSQL).

## 3. Démarrage rapide

Un script PowerShell par mission. Chacun démarre seulement les services nécessaires (profils Compose), fait une pause avant chaque étape (`-SansPause` pour tout enchaîner) et écrit ses preuves dans `preuves/`. À lancer depuis la racine du dépôt (terminal de Docker Desktop ou PowerShell) :

```powershell
git clone <url> ; cd <depot>

# 1. Données, lakehouse, batch, benchmarks (générateur graine 42, échelles 0.1, 0.5 et 1) : 30 à 45 min
powershell -ExecutionPolicy Bypass -File .\scripts\mission3_4_batch.ps1
# 2. Cassandra et CockroachDB : chargement depuis Silver, requêtes, transaction (après 1)
powershell -ExecutionPolicy Bypass -File .\scripts\mission2_bases.ps1
# 3. Kafka et Spark Structured Streaming : 100/s, 1 000/s, scénario mix, reprise après kill -9 (environ 25 min)
powershell -ExecutionPolicy Bypass -File .\scripts\mission5_streaming.ps1
# 4. Feast (après 1)
powershell -ExecutionPolicy Bypass -File .\scripts\mission6_feast.ps1
# 5. Panne de 1 puis 2 nœuds CockroachDB sous charge (après 2)
powershell -ExecutionPolicy Bypass -File .\scripts\mission7_panne_crdb.ps1
# 6. Spark sur Kubernetes, 1, 2 et 4 executors (Kubernetes de Docker Desktop actif)
powershell -ExecutionPolicy Bypass -File .\scripts\mission7_k8s.ps1

# Arrêt (ajouter -v pour effacer aussi le volume de données)
docker compose --profile "*" down
```

Sans PowerShell (Linux, macOS), les mêmes commandes Python se lancent dans le conteneur :

```bash
docker compose --profile spark up -d
docker exec -w /home/jovyan/work pf-spark python generateur/generer_donnees_projet.py --echelle 0.1 --sortie data/brut/e01
docker exec -w /home/jovyan/work pf-spark python -m src.batch.bronze --source data/brut/e01
docker exec -w /home/jovyan/work pf-spark python -m src.batch.silver --source data/brut/e01
docker exec -w /home/jovyan/work pf-spark python -m src.batch.gold
docker compose --profile cassandra --profile cockroach up -d     # bases
docker compose --profile kafka up -d                             # Kafka
```

Interfaces : JupyterLab http://localhost:8888 · Spark UI http://localhost:4040 · console CockroachDB http://localhost:8080

**Durée totale constatée :** 3 min 8 s pour Bronze → Silver → Gold à l'échelle 0.1, 3 min 53 s à l'échelle 1 (génération en plus : 7 s et 61 s).

## 4. Architecture

Le détail (schéma, CAP, réplication, consensus, points de défaillance) est dans [docs/architecture.md](docs/architecture.md).

![Architecture](docs/img/architecture.png)

| Composant | Choix | Justification |
|---|---|---|
| Interactions | Cassandra 5.0, 1 nœud (RF 1 ici, RF 3 + `LOCAL_QUORUM` en production) | Écritures massives et toujours disponibles (AP), requêtes connues à l'avance par clé de partition. |
| Commandes et paiements | CockroachDB, **3 nœuds**, RF 3, Raft | Transactions SERIALIZABLE et contraintes d'intégrité (CP) : un paiement ne doit jamais être perdu ni compté deux fois. |
| Base montrant la tolérance aux pannes | CockroachDB, 3 nœuds | Le quorum Raft (2 sur 3) se démontre en arrêtant 1 puis 2 nœuds sous charge. |
| Topics Kafka | `clicks` (clé `user_id`, 6 partitions), `orders` et `payments` (clé `order_id`, 3 partitions) | Ordre garanti par client et par commande ; 6 partitions pour paralléliser le flux le plus gros. |
| Moteur de flux | Spark Structured Streaming | Même moteur et même code que le batch, sink Delta idempotent (exactly-once avec les checkpoints). |
| Format de table | Delta Lake 3.2 | Transactions ACID sur fichiers, time travel, `RESTORE`, contrôle du schéma. |

**Points de défaillance identifiés :** Cassandra et Kafka à un seul nœud ; driver Spark unique (batch et streaming) ; une seule machine physique pour tout (les 3 nœuds CockroachDB partagent disque, mémoire et processeur) ; volume Docker `data` non répliqué.

## 5. Modèle de données

### Cassandra (`cql/schema.cql`)

```sql
CREATE TABLE interactions_par_client (... PRIMARY KEY ((user_id, mois), event_ts, event_id))
  WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC);                 -- historique d'un client
CREATE TABLE interactions_par_produit_jour (... PRIMARY KEY ((product_id, jour), event_ts, event_id));
CREATE TABLE interactions_par_produit_jour_seau (... PRIMARY KEY ((product_id, jour, seau), event_ts, event_id));
CREATE TABLE compteurs_produit_jour (... nb counter, PRIMARY KEY ((product_id, jour), event_type));
```

Une table par requête. Le mois dans la clé de partition borne la taille de l'historique d'un client.
**Point chaud :** avec `--skew 0.4`, la partition `(P00042, 2026-11-02)` contient 32 215 lignes. D'après `nodetool tablestats`, la plus grosse partition de la table pèse 1,36 Mo, pour 314 o en moyenne.
Avec 16 seaux (`seau = hash(event_id) mod 16`), le seau 0 de ce produit n'a plus que 1 963 lignes, et la plus grosse partition descend à 106 Ko. En contrepartie, une lecture complète du produit doit interroger les 16 seaux.

### CockroachDB (`sql/schema.sql`)

Tables `clients`, `produits`, `stocks`, `commandes`, `lignes_commande`, `paiements`, avec clés étrangères et contraintes `CHECK` (montant ≥ 0, stock ≥ 0, statut dans une liste). La contrainte `UNIQUE` sur `paiements.order_id` empêche d'enregistrer deux fois le paiement d'une commande. Un index haché (`USING HASH`) sur la date évite de concentrer les écritures récentes sur une seule range.
Chargement d'un mois (novembre) depuis Silver : 100 000 clients, 244 420 commandes, 427 447 lignes, 243 202 paiements. Contrôles SQL : aucun paiement d'un autre montant que sa commande, aucune commande dont les lignes ne somment pas au montant. Les 1 218 commandes sans paiement sont celles dont le paiement est en quarantaine Silver.
Les 3 nœuds sont vivants (`cockroach node status`), avec 3 replicas par range et des leaseholders répartis entre eux (28, 27 et 20).

Transaction « passer une commande » (`src/bases/transaction_crdb.py`, `preuves/logs/mission2_transaction.log`) :
- réussite : la commande, sa ligne et son paiement sont créés, le stock passe de 10 à 7 ;
- 50 articles pour un stock de 7 : la contrainte `CHECK (quantite >= 0)` échoue à l'étape 3, et le ROLLBACK annule aussi la commande créée à l'étape 1 ;
- paiement réémis (même `payment_id`) : refusé par la clé primaire, la commande n'est payée qu'une fois ;
- deux achats concurrents de 4 articles : stock final 2, comme attendu. Aucun nouvel essai n'a été nécessaire : CockroachDB a fait attendre la seconde transaction derrière le verrou de la première, au lieu de l'annuler (erreur 40001, que le code sait gérer).

Une commande à montant négatif et une commande d'un client inconnu sont refusées par la contrainte `CHECK` et par la clé étrangère (`sql/insertions_invalides.sql`).

### Lakehouse (Delta Lake, volume `data/lakehouse`)

| Couche | Tables | Partitionnement | Règles appliquées |
|---|---|---|---|
| Bronze | clients, produits, interactions, commandes, lignes_commande, paiements | interactions par `_jour` | copie brute, toutes colonnes en texte, + `_source_fichier`, `_ingestion_ts`, `_lot` |
| Silver | mêmes tables + `*_quarantaine` | interactions par `date_evenement`, commandes par `mois` | typage, déduplication sur l'identifiant métier, règles de qualité (motif de rejet), enrichissement, événements tardifs marqués |
| Gold | `dim_client`, `dim_produit`, `dim_date`, `fait_ventes`, `kpi_ventes_jour`, `fait_interactions_jour`, `kpi_popularite_produit`, `kpi_categorie_mois` | `fait_ventes` par `mois` | commandes payées avec paiement valide uniquement, agrégats métier |

Contrôle Silver à l'échelle 1 (`preuves/metriques/silver.json`) : les doublons retirés et les lignes rejetées sont exactement ceux injectés par le générateur (commandes 5 000 et 2 500, paiements 5 000 et 2 500, interactions 50 000 et 25 000). 99 383 événements tardifs sont marqués, pour 99 894 injectés : la différence correspond aux tardifs qui étaient aussi des doublons ou des invalides.

**Versioning** (`preuves/logs/mission3_versioning.log`) : un mauvais lot (CA recalculé depuis Bronze sans déduplication) écrit la version 1 de `gold/kpi_ventes_jour`, soit 68 986 843,80 € au lieu de 67 254 424,94 €. La version 0 se relit avec `versionAsOf`, puis `RESTORE TABLE … TO VERSION AS OF 0` rétablit le bon CA en 6,5 s. Une écriture au mauvais schéma est refusée (`DELTA_FAILED_TO_MERGE_FIELDS`).

## 6. Traitements

### Spark batch

Indicateurs (`src/batch/gold.py`) : CA, nombre de commandes, clients et panier moyen par jour ; popularité des produits (vues, ajouts au panier, commandes, score et rang) ; CA par catégorie et par mois.
Un paiement réémis n'est compté qu'une fois : Silver déduplique sur `payment_id`, puis Gold ne garde que les paiements valides rattachés à une commande valide.
À l'échelle 1, le CA Gold vaut 67 254 424,94 €. Un calcul naïf sur Bronze donne 68 440 492,93 € : il compte 434 496 paiements valides au lieu de 430 223 distincts, d'où 1 186 067,99 € de trop.
Les plans (`explain("formatted")`) sont dans `preuves/plans/`.

### Streaming (`src/streaming/pipeline.py`)

- Kafka → Bronze Delta (messages bruts : clé, valeur, partition, offset).
- Deux agrégations sur le temps de l'événement : clics et achats par produit sur des fenêtres d'1 minute ; paiements validés sur 5 minutes.
- Watermark de 2 minutes et `dropDuplicatesWithinWatermark` sur l'identifiant de l'événement.
- Un checkpoint par requête ; sink Delta idempotent.
- Les événements plus tardifs que le watermark sortent des fenêtres, mais restent en Bronze, où un recalcul batch peut les reprendre.

Mesures (`preuves/metriques/flux_mesures.json`, progression lot par lot dans `flux_<essai>.jsonl`) :
- **Livraison :** dans les quatre essais, Bronze contient exactement autant de messages que Kafka (0 perdu, aucun lot écrit deux fois) ; aucune fenêtre n'est écrite deux fois.
- **Déduplication :** dans l'essai « qualité », 506 messages réémis sont gardés en Bronze (brut) mais comptés une seule fois dans les fenêtres ; 359 invalides sont isolés ; 429 événements plus tardifs que le watermark sont écartés des fenêtres.
- **Délai d'émission des fenêtres :** environ 135 s après la fin d'une fenêtre d'1 minute. C'est le prix du mode append : une fenêtre n'est écrite qu'une fois le watermark de 2 minutes dépassé, donc définitive. Un essai de 3 minutes ne ferme donc que peu de fenêtres, et la fenêtre de paiements de 5 minutes n'a eu le temps de se fermer que dans l'essai normal.
- **Garantie obtenue :** exactly-once jusqu'aux tables Delta. Kafka rejoue les offsets du lot interrompu, et le puits Delta ignore un lot déjà validé, grâce à l'identifiant du lot enregistré dans le journal de transactions.

## 7. Spark sur Kubernetes

**Cluster utilisé :** Kubernetes intégré à Docker Desktop (kubeadm, 1 nœud). Il est déjà sur la machine, ce qui évite d'installer kind.

```bash
kubectl apply -f k8s/spark-rbac.yaml
kubectl -n ecommerce create configmap job-kpi --from-file=k8s/kpi_k8s.py --from-file=k8s/driver-template.yaml
kubectl apply -f k8s/spark-submit-kpi.yaml
kubectl -n ecommerce get pods -w
kubectl -n ecommerce logs -l spark-role=driver --tail=50
```

| Bloc du manifest | Rôle |
|---|---|
| `serviceAccountName: spark` + RoleBinding `edit` | le driver a le droit de créer et supprimer les pods executors dans le namespace `ecommerce` |
| `--deploy-mode cluster` | le driver tourne lui-même dans un pod du cluster, et non dans le pod qui lance `spark-submit` |
| `spark.executor.instances / cores / memory` | nombre d'executors (1, 2 puis 4), 1 cœur et 1 Gio chacun, request 500m pour tenir sur la machine |
| ConfigMap `job-kpi` + `driver-template.yaml` | le code du job est monté dans le driver, sans construire d'image dédiée |

**Preuves :** non encore exécuté (prévu après la revue du 13/01).
**Limites :** un seul nœud, donc on montre le mécanisme, pas la tolérance aux pannes ; si le driver meurt, le job échoue (il faudrait le Spark Operator, voir `k8s/sparkapplication-kpi.yaml`) ; le démarrage des pods coûte plusieurs secondes.

## 8. Feast (bonus)

```bash
python -m src.feast.features_spark                          # variables calculées avec Spark depuis Silver
cd src/feast/depot && ~/feast/bin/feast apply && cd -
~/feast/bin/python -m src.feast.feast_demo                  # jointure à date, contrôle, TTL, service en ligne
```

| Variable | Définition | Fenêtre |
|---|---|---|
| `user_clicks_24h` | nombre de clics du client | 24 h |
| `user_orders_7d` | commandes payées | 7 jours |
| `user_total_spend_30d` | montant total des commandes payées | 30 jours |
| `user_avg_order_30d` | panier moyen | 30 jours |
| `product_popularity_24h`, `product_units_sold_7d` | entité `produit` | 24 h, 7 jours |

**Horodatage :** la valeur calculée sur le jour J n'est connue qu'à J+1 00:00. C'est la date des instantanés, donc la jointure à date ne lit jamais l'avenir.
**TTL :** 2 jours. Au-delà, la variable est considérée comme périmée et Feast renvoie une valeur nulle.
**Résultat et contrôle :** à venir (exécution sur la machine de référence).

## 9. Expériences et résultats

Machine : 12 cœurs, 7,4 Gio pour Docker. Spark en `local[*]`, 24 partitions de shuffle, format Delta. Les médianes portent sur 3 essais, sauf mention contraire.

| Expérience | Configuration comparée | Résultat | Fichier de preuve |
|---|---|---|---|
| Jointures Spark | interactions (4 975 000) × produits : SortMergeJoin / broadcast / AQE par défaut | 4,67 s et 34,8 Mo de shuffle / 1,78 s et 0,1 Mo / 1,81 s ; résultats identiques | `preuves/metriques/bench_jointure.json`, `preuves/plans/bench_jointure_*.txt` |
| Skew | équilibré / `--skew 0.4` / salage (16) / AQE / broadcast | durée de la plus longue task : 0,55 s / 1,24 s / 1,14 s / (à refaire) / 0,01 s ; lignes reçues par la plus grosse task : 246 225 / 2 128 777 / 502 774 / (à refaire) / 136 | `preuves/metriques/bench_skew.json` |
| Scalabilité batch | échelles 0.1 / 0.5 / 1 (505 000 / 2 525 000 / 5 050 000 interactions) | 188,5 s / 201,1 s / 232,9 s pour Bronze + Silver + Gold (1 essai) | `preuves/metriques/scalabilite_batch.json` |
| Scalabilité streaming | 100 et 1 000 clics/s, 3 minutes chacun | débit traité 125/s et 1 061/s ; latence p50 5,4 s et 3,1 s, p95 26,3 s et 10,8 s ; 0 perte (18 000 et 180 000 messages) | `preuves/metriques/flux_mesures.json`, `preuves/logs/mission5_*.log` |
| Résilience | `kill -9` du driver de streaming en plein flux, relance sur les mêmes checkpoints | Kafka 24 675 messages = Bronze 24 675, 0 perdu ; 0 fenêtre en double ; premier lot repris 1 min 32 s après la panne, retard rattrapé à 1 min 43 s en un lot (8 725 lignes à 650/s) | `preuves/logs/mission7_reprise.log` |
| Résilience | CockroachDB sous charge : 3 nœuds / 1 arrêté / 2 arrêtés / redémarrages | 116 et 119 transactions/s avec 3 puis 2 nœuds (latence médiane 8 ms) ; avec 1 seul nœud, plus aucune écriture validée ; reprise environ 7 s après le retour du 2e nœud ; 0 perte, 1 commit ambigu | `preuves/logs/mission7_panne_crdb.log`, `preuves/metriques/panne_crdb*.json` |

Lecture rapide :
- **Jointures.** Diffuser la table produits (10 000 lignes) supprime le shuffle du gros côté. L'AQE choisit seul la diffusion, d'après la taille réelle mesurée.
- **Skew.** Sans correction, une task reçoit 40 % des lignes (2,1 millions contre 123 000 en médiane). Le salage ramène le maximum à 503 000 lignes ; la diffusion supprime le problème.
- **AQE contre skew.** La première mesure de la variante AQE n'a rien découpé. Les seuils de l'AQE portent sur les octets compressés du shuffle, et la partition chaude, faite d'une seule valeur répétée, se compresse très bien : elle restait sous le facteur de 3 × la médiane. Le benchmark règle maintenant les seuils d'après la taille mesurée et enregistre le plan final (`SortMergeJoin(skew=true)`) ; la mesure est à refaire.
- **Streaming.** La latence p95 est plus haute à 100/s qu'à 1 000/s : les premiers micro-lots, ralentis par le démarrage de Spark (jusqu'à 21 s), pèsent plus lourd quand il y a peu de messages. À 1 000/s, le débit traité suit le débit d'entrée, sans retard d'offsets.
- **Scalabilité.** Volume × 10, durée × 1,24 : à petite échelle, le temps est surtout fixe (démarrage de Spark, écritures Delta, petits fichiers) ; le débit passe de 2 679 à 21 683 lignes/s.

**Latence de bout en bout :** définie entre `ts_envoi` (horodatage posé par le producteur) et `_ecrit_a` (écriture de la ligne en Bronze par le micro-lot).

## 10. Résilience

**CockroachDB : panne de nœuds** (`scripts/mission7_panne_crdb.ps1`, `preuves/logs/mission7_panne_crdb.log`).
- **Protocole :** une charge de transactions (une commande et son paiement) tourne pendant 180 s, avec un délai maximal de 5 s par requête. On arrête `crdb3` à 40 s, puis `crdb2` à 80 s ; `crdb2` redémarre à 110 s, puis `crdb3` à 130 s. Chaque seconde, on note les transactions validées, les erreurs, la latence et le nœud qui a répondu.
- **3 nœuds, puis 2 :** 116 et 119 transactions/s, latence médiane 8 ms, aucune erreur. Les ranges gardent la majorité (2 replicas sur 3) : la perte d'un nœud ne se voit pas.
- **1 seul nœud :** plus de majorité, donc plus aucune écriture validée. La transaction en cours échoue par délai dépassé, puis le client reste bloqué sans réponse jusqu'au retour de `crdb2`. CockroachDB choisit la cohérence (CP) : il ne répond pas plutôt que de valider une écriture non répliquée.
- **Retour :** une première transaction est validée environ 7 s après le redémarrage de `crdb2`, et le débit normal revient à 11 s. Après le retour de `crdb3`, le débit se stabilise autour de 76 transactions/s et la latence médiane monte à 12 ms, le temps que le nœud rattrape les écritures manquées (cause exacte non isolée).
- **Bilan :** 14 195 transactions validées côté client, 14 196 présentes en base, toutes distinctes, chacune avec son paiement. Aucune perte et aucun doublon. La transaction de plus est un **commit ambigu** : le client a reçu une erreur, mais l'écriture avait été appliquée. Un client réel doit donc réessayer avec le même `order_id`, pour que la clé primaire empêche la double commande.
**Streaming : panne du driver** (`scripts/mission5_streaming.ps1`, `preuves/logs/mission7_reprise.log`).
- **Déroulé :** le producteur envoie 100 clics/s pendant 240 s, avec des doublons. Le driver est tué (`kill -9`) à 13:41:46 UTC, en pleine écriture de micro-lots ; le journal montre les lots interrompus. Le producteur continue sans consommateur, puis le pipeline est relancé 31 s plus tard sur les mêmes checkpoints.
- **Reprise :** Spark relit le journal des offsets et rejoue le lot 5, interrompu par la panne. Le premier lot reprend 61 s après la relance (démarrage de Spark compris), puis le lot 7 absorbe le retard accumulé : 8 725 lignes à 650 lignes/s.
- **Bilan :** 24 675 messages dans Kafka et 24 675 en Bronze, donc 0 perte et aucun lot écrit deux fois. Les 675 lignes de plus que les 24 000 événements distincts sont les doublons envoyés par le producteur ; Bronze les garde, puisqu'il stocke le brut. Aucune fenêtre en double.
- **Coût :** les événements publiés pendant la coupure attendent la reprise, d'où une latence p95 de 73 s et un maximum de 85 s pour cet essai.

C'est une reprise, pas de la haute disponibilité : entre la panne et le premier lot repris (1 min 32 s), rien n'est traité.

## 11. Limites connues et pistes

- **Une seule machine.** Les 3 nœuds CockroachDB et le nœud Kubernetes partagent processeur, disque et mémoire : on démontre des mécanismes (consensus, reprise, placement), pas des performances de cluster.
- **Cassandra et Kafka n'ont qu'un nœud :** pas de tolérance aux pannes pour ces deux briques. La configuration de production (3 nœuds, RF 3, `min.insync.replicas=2`) est décrite dans `docs/architecture.md`.
- **Spark tourne en `local[*]`** dans un conteneur : driver et executors partagent la même JVM. Le mode cluster est montré à part, sur Kubernetes.
- **Volumes traités.** Volumes cibles du sujet (échelle 1 : 5 050 000 interactions, 505 000 commandes et 505 000 paiements). Cassandra ne reçoit qu'une semaine du scénario skew (570 375 interactions, de 15 à 39 000 lignes/s selon la table), CockroachDB un mois (244 420 commandes).
- **Producteur Python.** Un seul processus : au-delà de quelques milliers de messages par seconde, c'est lui le goulot ; il signale son propre retard.
- **Sécurité.** Pas de TLS ni d'authentification (`--insecure`, PLAINTEXT) : environnement de démonstration local, aucun secret dans le dépôt.
- **Le client du test de panne** se connecte toujours à `crdb1`, qui n'est jamais arrêté. La bascule vers un autre nœud (la liste `crdb1,crdb2,crdb3` de la chaîne de connexion) n'est donc pas démontrée.
- **Avec plus de temps :** Cassandra et Kafka à 3 nœuds, Spark Operator, stockage objet (MinIO) au lieu du volume local.

## 12. Organisation du dépôt

L'organisation diffère un peu du modèle proposé : le code Python est un paquet (`src/`) importable par tous les jobs, et chaque mission a un script de démonstration qui produit ses preuves.

```
README.md                ce fichier
docker-compose.yml       services par profils : spark, kafka, cassandra, cockroach
docs/                    architecture.md (+ schéma dans img/), fiche_revue.md, adr/
rapport/                 rapport technique : rapport.pdf, sa source rapport.html, graphiques.py et img/
generateur/              générateur du kit (inchangé) et son README
src/commun/              configuration, session Spark, journal des mesures, métriques de la Spark UI
src/batch/               Bronze, Silver, Gold, versioning
src/bases/               chargement Cassandra et CockroachDB, transaction, charge pendant la panne
src/streaming/           job Structured Streaming et mesures
src/feast/               variables Spark, dépôt Feast (depot/), démonstration
benchmarks/              jointures, skew, scalabilité
cql/, sql/               schémas et requêtes de vérification
k8s/                     manifests Kubernetes et job Spark
scripts/                 un script PowerShell par mission
preuves/                 logs/, metriques/ (JSON), plans/ (explain), captures/
```

**Non versionné** (voir `.gitignore`) : données générées, lakehouse, checkpoints et variables Feast (tout est dans le volume Docker `data/`), registre Feast, secrets.
