-- Projet final -- Malo Hery
-- Requêtes de vérification CockroachDB (lancées par scripts/mission2_bases.ps1 avec cockroach sql -f).
-- \unset errexit : une requête en erreur n'arrête pas les suivantes.
\unset errexit
SET database = ecommerce;

-- Volumes chargés
SELECT 'clients' AS t, count(*) FROM clients UNION ALL SELECT 'produits', count(*) FROM produits
UNION ALL SELECT 'commandes', count(*) FROM commandes UNION ALL SELECT 'lignes_commande', count(*) FROM lignes_commande
UNION ALL SELECT 'paiements', count(*) FROM paiements;

-- Chiffre d'affaires des commandes payées (paiement validé), à comparer avec gold/kpi_ventes_jour du même mois
SELECT date_trunc('month', c.date_commande) AS mois, count(*) AS commandes, sum(c.montant) AS chiffre_affaires
FROM commandes c JOIN paiements p ON p.order_id = c.order_id
WHERE c.statut = 'payee' AND p.statut = 'valide'
GROUP BY 1 ORDER BY 1;

-- Intégrité. Commandes sans paiement : ce sont celles dont le paiement a été mis en quarantaine en Silver (montant
-- invalide, ou order_id remplacé par une commande inconnue) ; le générateur en injecte 2 500 sur deux mois, donc
-- environ 1 250 pour un mois. Aucun paiement ne doit avoir un autre montant que sa commande.
SELECT count(*) AS commandes_paiement_en_quarantaine FROM commandes c
  WHERE NOT EXISTS (SELECT 1 FROM paiements p WHERE p.order_id = c.order_id);
SELECT count(*) AS montants_differents FROM commandes c JOIN paiements p ON p.order_id = c.order_id
  WHERE c.montant <> p.montant;
SELECT count(*) AS commandes_dont_lignes_ne_somment_pas FROM (
  SELECT c.order_id FROM commandes c JOIN lignes_commande l ON l.order_id = c.order_id
  GROUP BY c.order_id, c.montant HAVING abs(sum(l.quantite * l.prix_unitaire) - c.montant) > 0.01);

-- Les contraintes refusent une donnée invalide (montant négatif, client inconnu) :
-- INSERT INTO commandes VALUES ('X1', 'U000001', -5, 'payee', now(), 1);    -> violates check constraint
-- INSERT INTO commandes VALUES ('X2', 'INCONNU', 5, 'payee', now(), 1);     -> violates foreign key constraint

-- Topologie : réplication x3 (zone par défaut), répartition des ranges et des leaseholders.
-- (Les nœuds vivants sont listés par « cockroach node status » dans le script : depuis la v26, crdb_internal est
-- fermé par défaut aux requêtes SQL.)
SHOW ZONE CONFIGURATION FROM RANGE default;
SELECT lease_holder, count(*) AS ranges FROM [SHOW RANGES FROM TABLE commandes WITH DETAILS] GROUP BY 1 ORDER BY 1;
SELECT index_name, count(*) AS ranges FROM [SHOW RANGES FROM TABLE commandes WITH INDEXES] GROUP BY 1 ORDER BY 1;
