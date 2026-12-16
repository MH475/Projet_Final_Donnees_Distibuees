# Projet final -- Malo Hery
"""Trouver et arrêter un processus du conteneur par un motif de sa ligne de commande (sans pkill).

    python -m src.commun.processus --motif src.streaming.pipeline --signal 9     # crash brutal (kill -9)
    python -m src.commun.processus --motif generer_donnees_projet --signal 2     # équivalent de Ctrl+C
"""
import argparse
import os
import signal


def trouver(motif):
    res = []
    for pid in os.listdir("/proc"):
        if not pid.isdigit() or int(pid) == os.getpid():
            continue
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                cmd = f.read().replace(b"\0", b" ").decode(errors="replace").strip()
        except OSError:
            continue
        if motif in cmd and "src.commun.processus" not in cmd:
            res.append((int(pid), cmd))
    return res


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--motif", required=True)
    p.add_argument("--signal", type=int, default=int(signal.SIGTERM))
    a = p.parse_args()
    for pid, cmd in trouver(a.motif):
        try:
            os.kill(pid, a.signal)
            print(f"signal {a.signal} -> {pid} : {cmd[:120]}")
        except OSError as e:
            print(f"impossible pour {pid} : {e}")


if __name__ == "__main__":
    main()
