# Projet final -- Malo Hery
"""Mission 7 : charge transactionnelle continue sur CockroachDB pendant qu'on arrête des nœuds.

    python -m src.bases.charge_panne_crdb --duree 180 --sortie preuves/metriques/panne_crdb.json

Chaque transaction crée une commande et son paiement (identifiants uniques, numérotés). Chaque seconde, on
note : transactions validées, erreurs, latence médiane et maximale, nœud qui a servi la requête.
Le script tp scripts/mission7_panne_crdb.ps1 arrête puis redémarre des nœuds pendant ce temps et ajoute
ses événements au fichier (evenements.jsonl). À la fin : toutes les transactions validées sont-elles
présentes (pas de perte) ? Y a-t-il des doublons ?
"""
import argparse
import json
import statistics
import time
from datetime import datetime, timezone

from src.bases.crdb import connecter


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--duree", type=int, default=180)
    p.add_argument("--sortie", default="preuves/metriques/panne_crdb.json")
    p.add_argument("--prefixe", default=datetime.now(timezone.utc).strftime("PANNE%H%M%S"))
    a = p.parse_args()
    conn = None
    user = None
    valides, secondes = [], []
    debut = time.time()
    n = 0
    while time.time() - debut < a.duree:
        s0 = time.time()
        sec = {"t": round(s0 - debut), "ok": 0, "erreurs": 0, "latences_ms": [], "noeuds": set(), "messages": set()}
        while time.time() - s0 < 1.0:
            try:
                if conn is None:
                    conn = connecter(autocommit=True)
                    conn.execute("SET statement_timeout = '5s'")      # sans majorité, une écriture attendrait sans fin
                    user = user or conn.execute("SELECT user_id FROM clients LIMIT 1").fetchone()[0]
                n += 1
                oid = f"{a.prefixe}-{n:07d}"
                t = time.time()
                with conn.transaction():
                    conn.execute("INSERT INTO commandes VALUES (%s, %s, 10.00, 'payee', now(), 1)", (oid, user))
                    conn.execute("INSERT INTO paiements VALUES (%s, %s, 10.00, 'valide', 'carte', now())",
                                 ("PAY-" + oid, oid))
                sec["latences_ms"].append((time.time() - t) * 1000)
                sec["ok"] += 1
                valides.append(oid)
                # nœud qui a servi la transaction : l'hôte choisi par libpq dans la liste crdb1,crdb2,crdb3
                # (sans requête SQL : depuis la v26, crdb_internal est fermé par défaut)
                sec["noeuds"].add(conn.info.host)
            except Exception as e:
                sec["erreurs"] += 1
                sec["messages"].add(type(e).__name__ + ": " + str(e).splitlines()[0][:80])
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
                time.sleep(0.5)
        lat = sec.pop("latences_ms")
        sec.update({"lat_med_ms": round(statistics.median(lat), 1) if lat else None,
                    "lat_max_ms": round(max(lat), 1) if lat else None,
                    "noeuds": sorted(sec["noeuds"]), "messages": sorted(sec["messages"])})
        secondes.append(sec)
        print(f"t={sec['t']:>4}s  ok {sec['ok']:>4}  erreurs {sec['erreurs']:>3}  latence méd {sec['lat_med_ms']} ms"
              f"  max {sec['lat_max_ms']} ms  nœud(s) {sec['noeuds']}  {'; '.join(sec['messages'])[:100]}", flush=True)
    # bilan : tout ce qui a été validé est-il là, une seule fois ?
    for _ in range(30):
        try:
            conn = connecter(autocommit=True)
            break
        except Exception:
            time.sleep(2)
    presents = conn.execute("SELECT count(*), count(DISTINCT order_id) FROM commandes WHERE order_id LIKE %s",
                            (a.prefixe + "-%",)).fetchone()
    pay = conn.execute("SELECT count(*) FROM paiements WHERE order_id LIKE %s", (a.prefixe + "-%",)).fetchone()[0]
    bilan = {"transactions_validees_cote_client": len(valides), "commandes_presentes": presents[0],
             "commandes_distinctes": presents[1], "paiements_presents": pay,
             "perdues": len(set(valides) - set(r[0] for r in conn.execute(
                 "SELECT order_id FROM commandes WHERE order_id LIKE %s", (a.prefixe + "-%",)).fetchall())),
             # validées en base sans que le client ait reçu la confirmation (connexion coupée pendant le COMMIT)
             "ambigues": presents[1] - len(set(valides)),
             "secondes": secondes}
    print(f"\nValidées côté client : {len(valides)} ; présentes en base : {presents[0]} "
          f"(distinctes {presents[1]}) ; paiements : {pay}")
    with open(a.sortie, "w", encoding="utf-8") as f:
        json.dump(bilan, f, indent=1, ensure_ascii=False, default=list)


if __name__ == "__main__":
    main()
