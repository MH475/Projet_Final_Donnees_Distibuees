-- Projet final -- Malo Hery
-- CockroachDB : commandes et paiements, avec contraintes d'intégrité (cluster de 3 nœuds, réplication x3, Raft).
-- Toutes les transactions sont SERIALIZABLE (niveau par défaut de CockroachDB).

CREATE DATABASE IF NOT EXISTS ecommerce;
SET database = ecommerce;

CREATE TABLE IF NOT EXISTS clients (
  user_id           STRING PRIMARY KEY,
  date_inscription  DATE NOT NULL,
  ville             STRING NOT NULL,
  segment           STRING NOT NULL CHECK (segment IN ('standard', 'premium'))
);

CREATE TABLE IF NOT EXISTS produits (
  product_id  STRING PRIMARY KEY,
  categorie   STRING NOT NULL,
  prix        DECIMAL(10, 2) NOT NULL CHECK (prix > 0)
);

-- Stock disponible : sert à la transaction métier « passer une commande » (ne peut pas devenir négatif)
CREATE TABLE IF NOT EXISTS stocks (
  product_id  STRING PRIMARY KEY REFERENCES produits (product_id),
  quantite    INT NOT NULL CHECK (quantite >= 0)
);

CREATE TABLE IF NOT EXISTS commandes (
  order_id       STRING PRIMARY KEY,
  user_id        STRING NOT NULL REFERENCES clients (user_id),
  montant        DECIMAL(12, 2) NOT NULL CHECK (montant >= 0),
  statut         STRING NOT NULL CHECK (statut IN ('payee', 'en_attente', 'annulee', 'remboursee', 'creee')),
  date_commande  TIMESTAMP NOT NULL,
  nb_articles    INT NOT NULL CHECK (nb_articles > 0),
  -- index par client et date, haché pour ne pas concentrer les écritures récentes sur une seule range
  INDEX commandes_client_date (user_id, date_commande DESC),
  INDEX commandes_date (date_commande) USING HASH
);

CREATE TABLE IF NOT EXISTS lignes_commande (
  order_id       STRING NOT NULL REFERENCES commandes (order_id) ON DELETE CASCADE,
  num_ligne      INT NOT NULL,
  product_id     STRING NOT NULL REFERENCES produits (product_id),
  quantite       INT NOT NULL CHECK (quantite > 0),
  prix_unitaire  DECIMAL(10, 2) NOT NULL CHECK (prix_unitaire > 0),
  PRIMARY KEY (order_id, num_ligne)
);

-- Exactement un paiement par commande (UNIQUE) : un paiement réémis avec le même payment_id ou pour la même
-- commande est refusé par la base, il ne peut pas être compté deux fois.
CREATE TABLE IF NOT EXISTS paiements (
  payment_id     STRING PRIMARY KEY,
  order_id       STRING NOT NULL UNIQUE REFERENCES commandes (order_id),
  montant        DECIMAL(12, 2) NOT NULL CHECK (montant > 0),
  statut         STRING NOT NULL CHECK (statut IN ('valide', 'rembourse', 'echoue', 'en_cours')),
  moyen          STRING NOT NULL CHECK (moyen IN ('carte', 'paypal', 'virement')),
  date_paiement  TIMESTAMP NOT NULL
);
