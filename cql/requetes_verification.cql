-- Projet final -- Malo Hery
-- Requêtes de vérification Cassandra (lancées par scripts/mission2_bases.ps1 avec cqlsh -f).
-- Client d'exemple : U092878, présent dans la semaine chargée (1er au 7 novembre).
USE ecommerce;

-- Volumes chargés. COUNT(*) sur toute une table lit tout le nœud : à éviter en production ; ici cqlsh est lancé
-- avec --request-timeout=120 (le délai de 10 s par défaut est dépassé pour 570 000 lignes).
SELECT COUNT(*) AS interactions_par_client FROM interactions_par_client;
SELECT COUNT(*) AS interactions_par_produit_jour FROM interactions_par_produit_jour;

-- Requête 1 : historique d'un client, du plus récent au plus ancien (une seule partition lue)
SELECT event_ts, event_type, product_id, order_id
  FROM interactions_par_client WHERE user_id = 'U092878' AND mois = '2026-11' LIMIT 10;

-- Requête 2 : un produit sur une plage horaire d'un jour (une partition, lecture ordonnée par event_ts)
SELECT event_ts, event_type, user_id
  FROM interactions_par_produit_jour
  WHERE product_id = 'P00042' AND jour = '2026-11-02'
    AND event_ts >= '2026-11-02 10:00:00+0000' AND event_ts < '2026-11-02 11:00:00+0000' LIMIT 10;

-- Le point chaud : taille de la partition du produit vedette, avec et sans seaux
SELECT COUNT(*) AS lignes_partition_sans_seau
  FROM interactions_par_produit_jour WHERE product_id = 'P00042' AND jour = '2026-11-02';
SELECT COUNT(*) AS lignes_seau_0
  FROM interactions_par_produit_jour_seau WHERE product_id = 'P00042' AND jour = '2026-11-02' AND seau = 0;

-- Requête 3 : les compteurs d'un produit sur un jour
SELECT event_type, nb FROM compteurs_produit_jour WHERE product_id = 'P00042' AND jour = '2026-11-02';

-- Une requête que Cassandra refuse : filtrer sur une colonne hors clé de partition (il faudrait lire tout le cluster)
-- SELECT * FROM interactions_par_client WHERE event_type = 'purchase';   -> InvalidRequest (ALLOW FILTERING)

-- Cohérence : avec 1 nœud (RF = 1), ONE et QUORUM se valent ; QUORUM échouerait sur RF = 3 avec 2 nœuds tombés.
CONSISTENCY QUORUM;
SELECT COUNT(*) FROM interactions_par_client WHERE user_id = 'U092878' AND mois = '2026-11';
CONSISTENCY ONE;
