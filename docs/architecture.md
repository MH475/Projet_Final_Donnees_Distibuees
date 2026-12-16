# Mission 1 : architecture distribuée

**Auteur :** Malo Hery

## 1. Diagramme des composants et des flux

![Architecture](img/architecture.png)

*Source du diagramme : `docs/architecture.dot` (Graphviz). Version Mermaid, lisible directement sur GitHub ou GitLab :*

```mermaid
flowchart LR
    subgraph Sources["Simulateur e-commerce (generer_donnees_projet.py, graine 42)"]
        GH["Mode historique<br/>CSV : clients, produits, interactions,<br/>commandes, lignes, paiements"]
        GF["Mode flux<br/>événements JSON + ts_envoi"]
    end
    subgraph OLTP["Bases opérationnelles"]
        CAS[("Cassandra<br/>interactions<br/>1 nœud, RF=1 (limite)")]
        CRDB[("CockroachDB<br/>commandes, paiements<br/>3 nœuds, RF=3, Raft")]
    end
    subgraph Ingestion
        K["Kafka (KRaft)<br/>clicks 6 partitions, clé user_id<br/>orders 3, clé order_id<br/>payments 3, clé order_id"]
    end
    subgraph Lakehouse["Lakehouse Delta Lake (data/lakehouse)"]
        B["Bronze<br/>brut, rejouable<br/>+ _ingestion_ts, _lot, offsets"]
        S["Silver<br/>typé, dédupliqué, validé<br/>+ quarantaine"]
        G["Gold<br/>étoile : fait_ventes, dimensions<br/>KPI, fenêtres temps réel"]
    end
    SB["Spark batch<br/>(DataFrame, AQE)"]
    SS["Spark Structured Streaming<br/>watermark, dédup, checkpoints"]
    F["Feast (bonus)<br/>hors ligne : Parquet<br/>en ligne : SQLite"]
    BI["Restitution<br/>SQL, tableaux"]

    GH -->|exports batch| B
    GH -.->|chargement depuis Silver| CAS
    GH -.->|chargement depuis Silver| CRDB
    GF -->|producteur Kafka| K
    K -->|consommation directe| SS
    SS --> B
    SS --> G
    B --> SB --> S --> SB
    SB --> G
    G --> BI
    S --> F
    G --> F
```

**Environnements d'exécution.**
- Docker Compose, avec un profil par groupe de services : `spark`, `kafka`, `cassandra`, `cockroach`. On ne lance que ce dont l'étape a besoin, ce qui permet de tenir sur un portable.
- Kubernetes (intégré à Docker Desktop) pour l'essai de Spark en mode cluster.
- Ces environnements ne sont pas des étapes du pipeline.

**Lecture des flux.**
- **Historique.** Les exports du simulateur entrent tels quels en Bronze (un lot = une version Delta). Spark batch construit ensuite Silver, puis Gold. Les bases opérationnelles sont alimentées depuis Silver : seules des lignes valides y entrent, et leurs contraintes refuseraient les autres.
- **Continu.** Le moteur de streaming consomme Kafka directement, sans attendre d'export. Il écrit les messages bruts en Bronze (rejouables) et les agrégats fenêtrés en Gold.
- **Rejeu.** Deux sources de rejeu sont possibles :
  - Kafka, à partir d'un offset (rétention de 7 jours) ;
  - Bronze, en batch, pour recalculer exactement ce que le streaming a écarté (événements trop tardifs).

## 2. Justification des choix

| Composant | Rôle | Pourquoi ce choix |
|---|---|---|
| **Cassandra** | interactions (clics, paniers, achats) | Le volume d'écriture est le plus fort de la plateforme (5 millions de lignes, append only). Les requêtes sont connues d'avance et partent toujours d'une clé : historique d'un client, activité d'un produit sur un jour. Cassandra écrit en O(1), sans coordination globale, sur une architecture sans maître. Sa cohérence est réglable par requête (ONE, QUORUM). Un clic perdu ou relu un peu en retard est acceptable : c'est un choix AP. |
| **CockroachDB** | commandes, paiements, stocks | Ce sont des données monétaires. Il faut des transactions ACID multi-lignes (commande, lignes, stock et paiement atomiques), l'isolation SERIALIZABLE et des contraintes d'intégrité (FK, CHECK, UNIQUE). CockroachDB les fournit tout en restant distribué et répliqué (Raft) : c'est un choix CP, qui refuse d'écrire plutôt que de diverger. |
| **Kafka** | ingestion temps réel | Journal partitionné, persistant et rejouable. Il découple les producteurs des consommateurs, absorbe les pics (rétention) et garantit l'ordre par clé dans une partition. Plusieurs consommateurs indépendants peuvent lire le même flux (streaming, Bronze, rejeu). |
| **Spark Structured Streaming** | traitement continu | Même moteur et même API DataFrame que le batch (une seule compétence, un seul code de règles). Il gère le temps événement, les watermarks, la déduplication avec état, les checkpoints, et un puits Delta transactionnel qui donne l'exactly-once jusqu'aux tables. Une latence de quelques secondes suffit à nos usages (tableaux de bord, alertes). Flink n'apporterait qu'une latence plus basse (TP 11), au prix d'un second moteur. |
| **Delta Lake** | format des tables | Transactions ACID sur fichiers Parquet, versioning (time travel, RESTORE), contrôle du schéma, et puits de streaming idempotent. Il s'intègre nativement à Spark 3.5 (`delta-spark` 3.2). |

## 3. Réplication, partitionnement, consensus et CAP

### Partitionnement

| Composant | Clé | Effet |
|---|---|---|
| Kafka `clicks` | `user_id`, 6 partitions | Ordre garanti des événements d'un client ; parallélisme de lecture = 6 tâches |
| Kafka `orders`, `payments` | `order_id`, 3 partitions | Une commande et son paiement ont la même clé, donc la même partition dans chaque topic : une jointure flux-flux future se ferait sans re-partitionner |
| Cassandra | `(user_id, mois)`, `(product_id, jour[, seau])` | Hachage Murmur3 de la clé de partition, réparti sur l'anneau. Le mois et le jour bornent la taille des partitions. Le seau casse le point chaud d'un produit vedette. |
| CockroachDB | ranges d'environ 512 Mo, découpées par plage de clé primaire | Un index haché (`USING HASH`) sur `date_commande` évite que toutes les écritures récentes tombent dans la même range. |
| Delta (Silver, Gold) | `date_evenement` (interactions), `mois` (commandes, paiements, faits) | *Partition pruning* sur les filtres temporels, sans multiplier les petits fichiers |
| Spark | `spark.sql.shuffle.partitions` = 24 (batch), 6 (streaming) ; AQE fusionne les partitions | Mesuré dans `benchmarks/` |

### Réplication et consensus

- **CockroachDB : RF = 3, une range = un groupe Raft.**
  - Une écriture est validée quand la majorité (2 réplicas sur 3) l'a écrite dans son journal Raft.
  - Le *leaseholder* sert les lectures cohérentes.
  - Avec 3 nœuds, le cluster tolère **1** nœud en panne.
  - Avec 2 nœuds perdus, les ranges n'ont plus de majorité : les écritures sont **refusées** (pas de cerveau divisé). C'est le protocole de `mission7_panne_crdb.ps1`.
- **Cassandra : réplication sans maître.**
  - Le facteur RF se règle par keyspace ; la cohérence se règle par requête (R + W > RF donne une lecture de sa propre écriture).
  - Les écarts sont réparés par *hinted handoff*, *read repair* et `nodetool repair`. Les conflits sont résolus par horodatage (*last write wins*).
  - Pas de consensus pour les écritures normales (Paxos seulement pour les LWT, `IF NOT EXISTS`).
  - **Ici, 1 seul nœud (RF = 1)** : c'est une limite assumée. La tolérance aux pannes est démontrée sur CockroachDB.
- **Kafka : 1 broker (RF = 1)** en local. En production : 3 brokers, `replication.factor=3`, `min.insync.replicas=2`, `acks=all` (déjà utilisé par le producteur). Le contrôleur KRaft est lui-même un quorum Raft.

### Compromis CAP en cas de partition réseau

| Système | Choix | Comportement observé ou attendu |
|---|---|---|
| CockroachDB | **CP** | Le côté minoritaire d'une partition ne peut ni écrire ni lire de façon cohérente : il renvoie des erreurs ou des timeouts. Le côté majoritaire continue. Aucune divergence. |
| Cassandra | **AP** (réglable) | Avec ONE, chaque côté accepte les écritures et réconcilie ensuite (LWW). Avec QUORUM, le côté minoritaire refuse : on peut acheter de la cohérence avec de la disponibilité. |
| Kafka | **CP** pour une partition | Avec `acks=all` et `min.insync.replicas=2`, une partition sans assez de réplicas synchronisés refuse les écritures. |
| Spark Streaming | sans objet (pas de stockage propre) | Après une panne, il reprend depuis le checkpoint : c'est de la **reprise de traitement**, pas de la haute disponibilité. Pendant la panne, rien n'est traité, et le retard s'accumule dans Kafka. |

## 4. Points de défaillance principaux

| Composant | Conséquence d'une panne | Parade dans ce projet | En production |
|---|---|---|---|
| Driver Spark (batch ou streaming) | Le job s'arrête | Checkpoints et puits Delta idempotent : reprise sans perte ni doublon (mesurée) | Redémarrage automatique (Kubernetes, Spark Operator `restartPolicy`) |
| Broker Kafka unique | Plus d'ingestion ; producteurs en erreur après leurs tentatives | Aucune (limite assumée) | 3 brokers, RF = 3 |
| Nœud CockroachDB | Aucune interruption tant que la majorité est là | Démontré (mission 7) | Au moins 3 nœuds sur 3 zones |
| Nœud Cassandra unique | Plus d'écriture des interactions | Aucune (limite) | RF = 3, QUORUM, plusieurs racks |
| Volume `data/` (lakehouse) | Perte des tables | Bronze rejouable depuis les exports et depuis Kafka (7 jours) | Stockage objet répliqué (S3, ADLS) |
| Producteur Python | Débit plafonné (un seul processus) | Mesuré : il signale lui-même son retard | Plusieurs instances, clés réparties |
