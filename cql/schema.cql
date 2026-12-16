-- Projet final -- Malo Hery
-- Cassandra : les interactions (clics, paniers, achats), modélisées pour les requêtes.
-- Règle Cassandra : une table par requête ; la clé de partition dit OÙ sont les données (quel nœud),
-- les colonnes de clustering disent dans quel ORDRE elles sont rangées dans la partition.
--
-- Topologie de ce projet : 1 seul nœud (RF = 1), faute de mémoire sur le portable. C'est une limite assumée :
-- la tolérance aux pannes est démontrée sur CockroachDB (3 nœuds). En production : 3 nœuds au moins,
-- NetworkTopologyStrategy {'dc1': 3}, écritures et lectures en QUORUM (2 + 2 > 3 : lecture de sa propre écriture).

CREATE KEYSPACE IF NOT EXISTS ecommerce
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1};

USE ecommerce;

-- Requête 1 : « historique d'un client » (ses derniers événements, du plus récent au plus ancien)
--   SELECT * FROM interactions_par_client WHERE user_id = ? AND mois = ? LIMIT 50;
-- Partition (user_id, mois) : un client très actif ne crée pas une partition infinie (une par mois).
CREATE TABLE IF NOT EXISTS interactions_par_client (
  user_id      text,
  mois         text,          -- 'AAAA-MM' : borne la taille de la partition
  event_ts     timestamp,
  event_id     text,
  event_type   text,
  product_id   text,
  session_id   text,
  order_id     text,
  PRIMARY KEY ((user_id, mois), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC);

-- Requête 2 : « interactions d'un produit sur une période (un jour) »
--   SELECT * FROM interactions_par_produit_jour WHERE product_id = ? AND jour = ? AND event_ts >= ? AND event_ts < ?;
-- Risque de point chaud : un produit vedette (P00042 dans le scénario skew : 40 % des interactions) concentre
-- toutes ses lignes du jour dans UNE partition, donc sur les mêmes RF nœuds : partition énorme, nœuds surchargés.
CREATE TABLE IF NOT EXISTS interactions_par_produit_jour (
  product_id   text,
  jour         date,
  event_ts     timestamp,
  event_id     text,
  event_type   text,
  user_id      text,
  PRIMARY KEY ((product_id, jour), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts ASC, event_id ASC);

-- Correction du point chaud : un « seau » (0..15, haché de event_id) ajouté à la clé de partition.
-- Les lignes d'un produit-jour sont réparties sur 16 partitions (donc sur tous les nœuds d'un vrai cluster).
-- Prix : la lecture d'un produit-jour interroge les 16 seaux (16 requêtes parallèles, ou IN sur seau).
CREATE TABLE IF NOT EXISTS interactions_par_produit_jour_seau (
  product_id   text,
  jour         date,
  seau         int,
  event_ts     timestamp,
  event_id     text,
  event_type   text,
  user_id      text,
  PRIMARY KEY ((product_id, jour, seau), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts ASC, event_id ASC);

-- Requête 3 : « compteurs d'un produit par jour et par type » (tableau de bord), mis à jour par incrément.
CREATE TABLE IF NOT EXISTS compteurs_produit_jour (
  product_id   text,
  jour         date,
  event_type   text,
  nb           counter,
  PRIMARY KEY ((product_id, jour), event_type)
);
