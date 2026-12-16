-- Projet final -- Malo Hery
-- Les contraintes de CockroachDB refusent une donnée invalide (lancé par scripts/mission2_bases.ps1).
-- \unset errexit : le client continue après une erreur, pour montrer les deux refus.
\unset errexit
USE ecommerce;

-- 1. Montant négatif : refusé par la contrainte CHECK (montant >= 0)
INSERT INTO commandes (order_id, user_id, montant, statut, date_commande, nb_articles)
VALUES ('X1', 'U000001', -5, 'payee', now(), 1);

-- 2. Client inconnu : refusé par la clé étrangère commandes.user_id -> clients.user_id
INSERT INTO commandes (order_id, user_id, montant, statut, date_commande, nb_articles)
VALUES ('X2', 'INCONNU', 5, 'payee', now(), 1);

-- Rien n'a été écrit :
SELECT count(*) AS commandes_x FROM commandes WHERE order_id IN ('X1', 'X2');
