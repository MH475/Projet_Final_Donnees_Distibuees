# Projet final -- Malo Hery
"""Mission 2 : une transaction métier « passer une commande » et la preuve de son atomicité.

    python -m src.bases.transaction_crdb

La transaction fait, en une seule unité (SERIALIZABLE) :
  1. créer la commande ;  2. créer ses lignes ;  3. décrémenter le stock de chaque produit ;
  4. enregistrer le paiement ;  5. passer la commande à « payee ».
Scénarios démontrés :
  A  la transaction réussit : tout est visible ;
  B  stock insuffisant à l'étape 3 (CHECK quantite >= 0) : erreur -> ROLLBACK, rien n'est visible, pas même la
     commande créée à l'étape 1 ;
  C  paiement réémis (même payment_id) : refusé par la clé primaire -> la commande n'est pas facturée deux fois ;
  D  deux transactions concurrentes sur le même stock : SERIALIZABLE en fait échouer une (erreur 40001),
     qu'on rejoue : le stock final est exact.
"""
import threading
import time
import uuid
from datetime import datetime, timezone

from src.bases.crdb import connecter
from src.commun.config import Journal, titre


def passer_commande(conn, order_id, user_id, lignes, payment_id, pause_s=0.0):
    """Toute la commande dans une transaction ; lève une exception (et annule tout) si une étape échoue."""
    montant = round(sum(q * p for _, q, p in lignes), 2)
    maintenant = datetime.now(timezone.utc).replace(tzinfo=None)
    with conn.transaction():
        conn.execute("INSERT INTO commandes (order_id, user_id, montant, statut, date_commande, nb_articles) "
                     "VALUES (%s, %s, %s, 'creee', %s, %s)", (order_id, user_id, montant, maintenant, len(lignes)))
        for i, (produit, q, prix) in enumerate(lignes, start=1):
            conn.execute("INSERT INTO lignes_commande VALUES (%s, %s, %s, %s, %s)", (order_id, i, produit, q, prix))
            conn.execute("UPDATE stocks SET quantite = quantite - %s WHERE product_id = %s", (q, produit))
        if pause_s:
            time.sleep(pause_s)                    # élargit la fenêtre de conflit (scénario D)
        conn.execute("INSERT INTO paiements VALUES (%s, %s, %s, 'valide', 'carte', %s)",
                     (payment_id, order_id, montant, maintenant))
        conn.execute("UPDATE commandes SET statut = 'payee' WHERE order_id = %s", (order_id,))
    return montant


def etat(conn, order_id, produit):
    cmd = conn.execute("SELECT statut, montant FROM commandes WHERE order_id = %s", (order_id,)).fetchone()
    nl = conn.execute("SELECT count(*) FROM lignes_commande WHERE order_id = %s", (order_id,)).fetchone()[0]
    pay = conn.execute("SELECT count(*) FROM paiements WHERE order_id = %s", (order_id,)).fetchone()[0]
    stock = conn.execute("SELECT quantite FROM stocks WHERE product_id = %s", (produit,)).fetchone()[0]
    return {"commande": cmd and {"statut": cmd[0], "montant": float(cmd[1])}, "lignes": nl, "paiements": pay,
            "stock": stock}


def main():
    j = Journal("transaction")
    conn = connecter()
    conn.autocommit = True
    produit, prix = conn.execute("SELECT product_id, prix FROM produits ORDER BY product_id LIMIT 1").fetchone()
    prix = float(prix)
    user = conn.execute("SELECT user_id FROM clients ORDER BY user_id LIMIT 1").fetchone()[0]
    conn.execute("UPDATE stocks SET quantite = 10 WHERE product_id = %s", (produit,))
    print(f"Produit {produit} ({prix} €), stock remis à 10 ; client {user}")
    res = {}

    titre("A. Commande de 3 articles : la transaction réussit")
    oa = "TX-A-" + uuid.uuid4().hex[:8]
    passer_commande(conn, oa, user, [(produit, 3, prix)], "PAY-" + oa)
    res["A"] = etat(conn, oa, produit)
    print(res["A"])

    titre("B. Commande de 50 articles (stock : 7) : échec à l'étape 3, tout est annulé")
    ob = "TX-B-" + uuid.uuid4().hex[:8]
    try:
        passer_commande(conn, ob, user, [(produit, 50, prix)], "PAY-" + ob)
        res["B_erreur"] = None
    except Exception as e:
        res["B_erreur"] = f"{type(e).__name__}: {str(e).splitlines()[0]}"
        print("Erreur :", res["B_erreur"])
    res["B"] = etat(conn, ob, produit)
    print("Après ROLLBACK :", res["B"], "-> la commande créée à l'étape 1 n'existe pas")

    titre("C. Le même paiement réémis (même payment_id) : refusé, la commande n'est pas facturée deux fois")
    try:
        conn.execute("INSERT INTO paiements VALUES (%s, %s, %s, 'valide', 'carte', now())",
                     ("PAY-" + oa, oa, res["A"]["commande"]["montant"]))
        res["C_erreur"] = None
    except Exception as e:
        res["C_erreur"] = f"{type(e).__name__}: {str(e).splitlines()[0]}"
        print("Erreur :", res["C_erreur"])
    res["C"] = etat(conn, oa, produit)
    print("Paiements de la commande A :", res["C"]["paiements"])

    titre("D. Deux transactions concurrentes sur le même stock (SERIALIZABLE)")
    conn.execute("UPDATE stocks SET quantite = 10 WHERE product_id = %s", (produit,))
    journal = []

    def client(nom):
        c = connecter(autocommit=True)
        for essai in range(1, 6):
            oid = f"TX-D-{nom}-{uuid.uuid4().hex[:6]}"
            try:
                passer_commande(c, oid, user, [(produit, 4, prix)], "PAY-" + oid, pause_s=1.0)
                journal.append((nom, essai, "validée"))
                break
            except Exception as e:
                code = getattr(getattr(e, "diag", None), "sqlstate", None)
                journal.append((nom, essai, f"échec {code} : {str(e).splitlines()[0][:90]}"))
                if code != "40001":
                    break
                time.sleep(0.2 * essai)            # erreur de sérialisation : on rejoue la transaction
        c.close()

    fils = [threading.Thread(target=client, args=(n,)) for n in ("T1", "T2")]
    for f in fils:
        f.start()
    for f in fils:
        f.join()
    for l in journal:
        print(f"  {l[0]} essai {l[1]} : {l[2]}")
    stock = conn.execute("SELECT quantite FROM stocks WHERE product_id = %s", (produit,)).fetchone()[0]
    print(f"Stock final : {stock} (attendu 10 - 4 - 4 = 2)")
    res["D"] = {"journal": journal, "stock_final": stock}
    j.noter("scenarios", res)
    conn.close()


if __name__ == "__main__":
    main()
