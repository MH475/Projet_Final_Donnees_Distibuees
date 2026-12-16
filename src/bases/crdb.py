# Projet final -- Malo Hery
"""Connexion à CockroachDB (protocole PostgreSQL) depuis le conteneur Spark, avec bascule entre les 3 nœuds.

La chaîne de connexion liste les trois nœuds : si crdb1 ne répond pas, le pilote essaie crdb2 puis crdb3
(c'est ce que ferait un répartiteur de charge devant le cluster). Mode --insecure : TP local uniquement.
"""
import os

HOTES = os.environ.get("CRDB_HOTES", "crdb1,crdb2,crdb3")
DSN = f"host={HOTES} port=26257 user=root dbname=ecommerce sslmode=disable connect_timeout=3"
DSN_SANS_BASE = f"host={HOTES} port=26257 user=root dbname=defaultdb sslmode=disable connect_timeout=3"
JDBC = ("jdbc:postgresql://" + ",".join(f"{h}:26257" for h in HOTES.split(","))
        + "/ecommerce?sslmode=disable&reWriteBatchedInserts=true&loadBalanceHosts=true")


def connecter(base=True, autocommit=False):
    try:
        import psycopg
    except ImportError:
        raise SystemExit("Installer le pilote : pip install 'psycopg[binary]'")
    return psycopg.connect(DSN if base else DSN_SANS_BASE, autocommit=autocommit)


def executer_fichier(conn, chemin):
    """Exécute un fichier SQL (instructions séparées par des ';' en fin de ligne)."""
    with open(chemin, encoding="utf-8") as f:
        texte = "\n".join(l for l in f.read().splitlines() if not l.strip().startswith("--"))
    for instr in [x.strip() for x in texte.split(";\n") if x.strip()]:
        conn.execute(instr.rstrip(";"))
