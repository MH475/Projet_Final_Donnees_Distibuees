# Projet final -- Malo Hery
# Graphiques du rapport, calculés uniquement à partir des mesures de preuves/metriques/.
#   python graphiques.py <dossier preuves> <dossier de sortie>
import json
import os
import sys
from datetime import datetime

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager

PREUVES, SORTIE = sys.argv[1], sys.argv[2]
os.makedirs(SORTIE, exist_ok=True)

# Palette de référence (thème clair, image statique) : 3 premiers emplacements catégoriels, validés ensemble.
BLEU, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
TEXTE, TEXTE2, GRILLE, GRIS = "#191919", "#666666", "#e6e6e6", "#b3b3b3"
for f in ("/usr/share/fonts/opentype/inter/Inter-Regular.otf", "/usr/share/fonts/opentype/inter/Inter-SemiBold.otf"):
    if os.path.exists(f):
        font_manager.fontManager.addfont(f)
plt.rcParams.update({
    "font.family": "Inter", "font.size": 9, "text.color": TEXTE, "axes.labelcolor": TEXTE2,
    "axes.edgecolor": GRIS, "axes.linewidth": 0.8, "xtick.color": TEXTE2, "ytick.color": TEXTE2,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": GRILLE,
    "grid.linewidth": 0.6, "axes.axisbelow": True, "savefig.dpi": 200, "figure.dpi": 200,
    "legend.frameon": False, "axes.titlesize": 10, "axes.titleweight": "semibold", "axes.titlelocation": "left",
})


def charger(nom):
    return json.load(open(os.path.join(PREUVES, "metriques", nom), encoding="utf-8-sig"))


def dernier(nom):
    return charger(nom)["essais"][-1]["mesures"]


def fr(x, d=0):
    s = f"{x:,.{d}f}".replace(",", " ").replace(".", ",")
    return s


def sauver(fig, nom):
    fig.savefig(os.path.join(SORTIE, nom), bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("écrit", nom)


# 1. Jointures : durée médiane et volume de shuffle (deux graphiques, deux échelles)
j = dernier("bench_jointure.json")["resultats"]
noms = {"A_sort_merge": "A. SortMergeJoin\n(référence)", "B_broadcast": "B. Broadcast\nexplicite",
        "C_aqe_defaut": "C. AQE par défaut"}
cles = list(noms)
fig, (a1, a2) = plt.subplots(1, 2, figsize=(7.0, 2.4), gridspec_kw={"wspace": 0.45})
for ax, champ, titre, fmt in ((a1, "mediane_s", "Durée médiane (s, 3 essais)", 2),
                              (a2, "shuffle_mo", "Données échangées par le shuffle (Mo)", 1)):
    v = [j[k][champ] for k in cles]
    y = range(len(cles))
    ax.barh(y, v, height=0.5, color=BLEU)
    ax.set_yticks(list(y), [noms[k] for k in cles])
    ax.invert_yaxis()
    ax.set_title(titre)
    ax.grid(axis="y", visible=False)
    for i, x in enumerate(v):
        ax.text(x + max(v) * 0.02, i, fr(x, fmt), va="center", fontsize=8.5, color=TEXTE)
    ax.set_xlim(0, max(v) * 1.22)
a2.set_yticklabels([])
sauver(fig, "jointures.png")

# 2. Skew : lignes reçues par la task médiane et par la plus chargée (échelle logarithmique)
sk = dernier("bench_skew.json")["resultats"]
lib = {"1_equilibre_smj": "Données équilibrées", "2_skew_smj": "Skew 40 %, sans correction",
       "3_skew_salage": "Skew + salage (16)", "4_skew_aqe": "Skew + AQE (1re mesure)",
       "5_skew_broadcast": "Skew + broadcast"}
ks = list(lib)
fig, ax = plt.subplots(figsize=(7.0, 2.7))
y = list(range(len(ks)))
med = [sk[k]["stage_jointure"]["lignes_shuffle_mediane"] for k in ks]
mx = [sk[k]["stage_jointure"]["lignes_shuffle_max"] for k in ks]
ax.barh([i + 0.19 for i in y], med, height=0.34, color=AQUA, label="task médiane")
ax.barh([i - 0.19 for i in y], mx, height=0.34, color=ORANGE, label="task la plus chargée")
ax.set_xscale("log")
ax.set_yticks(y, [lib[k] for k in ks])
ax.invert_yaxis()
ax.grid(axis="y", visible=False)
for i in y:
    ax.text(mx[i] * 1.15, i - 0.19, fr(mx[i]), va="center", fontsize=8)
    ax.text(med[i] * 1.15, i + 0.19, fr(med[i]), va="center", fontsize=8, color=TEXTE2)
ax.set_xlim(20, 2e7)
ax.set_title("Lignes reçues par task dans le stage de jointure (échelle log)")
ax.legend(loc="lower right", fontsize=8)
sauver(fig, "skew.png")

# 3. Scalabilité batch : durée par étape et par volume (barres empilées)
sc = dernier("scalabilite_batch.json")["resultats"]
ech = sorted(sc, key=float)
fig, ax = plt.subplots(figsize=(7.0, 2.5))
gauche = [0] * len(ech)
for etape, coul in (("bronze", BLEU), ("silver", ORANGE), ("gold", AQUA)):
    v = [sc[e]["mediane"][etape] for e in ech]
    ax.barh(range(len(ech)), v, left=gauche, height=0.5, color=coul, label=etape.capitalize(),
            edgecolor="white", linewidth=1.5)
    for i, (g, x) in enumerate(zip(gauche, v)):
        ax.text(g + x / 2, i, fr(x), ha="center", va="center", fontsize=8, color="white")
    gauche = [g + x for g, x in zip(gauche, v)]
etiq = [f"échelle {e.replace('.', ',')}\n{fr(sc[e]['lignes']['interactions'])} interactions" for e in ech]
ax.set_yticks(range(len(ech)), etiq)
ax.invert_yaxis()
ax.grid(axis="y", visible=False)
for i, e in enumerate(ech):
    ax.text(gauche[i] + 3, i, f"{fr(sc[e]['mediane']['total'])} s · {fr(sc[e]['debit_interactions_par_s'])} lignes/s",
            va="center", fontsize=8.5)
ax.set_xlim(0, max(gauche) * 1.35)
ax.set_xlabel("secondes (1 essai par volume)")
ax.set_title("Bronze → Silver → Gold selon le volume", pad=18)
ax.legend(loc="lower right", bbox_to_anchor=(1.0, 1.0), ncol=3, fontsize=8)
sauver(fig, "scalabilite_batch.png")

# 4. Streaming : latence publication -> Bronze, par essai
fm = {}
for e in charger("flux_mesures.json")["essais"]:
    fm.update(e["mesures"])             # chaque essai est noté sous son nom ; le dernier passage l'emporte
ess = [("normal", "100/s"), ("charge", "1 000/s"), ("qualite", "100/s, anomalies"), ("reprise", "100/s, kill -9")]
fig, ax = plt.subplots(figsize=(7.0, 2.6))
x = list(range(len(ess)))
p50 = [fm[e]["clicks"]["latence_publication_bronze_s"]["p50"] for e, _ in ess]
p95 = [fm[e]["clicks"]["latence_publication_bronze_s"]["p95"] for e, _ in ess]
ax.bar([i - 0.19 for i in x], p50, width=0.34, color=BLEU, label="p50")
ax.bar([i + 0.19 for i in x], p95, width=0.34, color=ORANGE, label="p95")
for i in x:
    ax.text(i - 0.19, p50[i] + 1, fr(p50[i], 1), ha="center", fontsize=8)
    ax.text(i + 0.19, p95[i] + 1, fr(p95[i], 1), ha="center", fontsize=8)
ax.set_xticks(x, [f"{e.replace('qualite', 'qualité')}\n{d}" for e, d in ess])
ax.grid(axis="x", visible=False)
ax.set_ylabel("secondes")
ax.set_ylim(0, max(p95) * 1.15)
ax.set_title("Latence de bout en bout : publication Kafka → écriture en Bronze")
ax.legend(loc="upper left", fontsize=8)
sauver(fig, "streaming_latence.png")

# 5. Reprise du streaming : lignes par micro-lot de bronze_clicks, avec la panne
L = [json.loads(l) for l in open(os.path.join(PREUVES, "metriques", "flux_reprise.jsonl"))]
b = {}
for l in L:
    if l["requete"] == "bronze_clicks" and l["numInputRows"]:
        b[l["batchId"]] = l          # une mesure par lot
pts = sorted(b.values(), key=lambda l: l["batchId"])
t0 = datetime.fromisoformat(pts[0]["t"])
panne, relance = datetime.fromisoformat("2026-12-16T13:41:46+00:00"), datetime.fromisoformat("2026-12-16T13:42:17+00:00")
fig, ax = plt.subplots(figsize=(7.0, 2.4))
xs = [(datetime.fromisoformat(l["t"]) - t0).total_seconds() for l in pts]
ys = [l["numInputRows"] for l in pts]
ax.bar(xs, ys, width=5, color=BLEU)
ax.axvspan((panne - t0).total_seconds(), (datetime.fromisoformat(pts[[l["batchId"] for l in pts].index(6)]["t"]) - t0).total_seconds(),
           color=GRILLE, zorder=0)
ax.axvline((panne - t0).total_seconds(), color=TEXTE, lw=1)
ax.axvline((relance - t0).total_seconds(), color=TEXTE2, lw=1, ls="--")
ax.text((panne - t0).total_seconds() - 1.5, max(ys) * 0.93, "kill -9 du driver", fontsize=8, ha="right")
ax.text((relance - t0).total_seconds() + 1.5, max(ys) * 0.55, "relance\n(mêmes\ncheckpoints)", fontsize=8, color=TEXTE2)
i7 = [l["batchId"] for l in pts].index(7)
ax.text(xs[i7] + 4, ys[i7] * 0.95, f"lot 7 : {fr(ys[i7])} lignes\n(retard rattrapé)", fontsize=8)
ax.set_xlabel("secondes depuis le premier lot")
ax.set_ylabel("lignes par micro-lot")
ax.grid(axis="x", visible=False)
ax.set_title("Reprise du streaming après un kill -9 (topic clicks → Bronze)")
sauver(fig, "streaming_reprise.png")

# 6. Panne CockroachDB : transactions validées par seconde
P = charger("panne_crdb.json")["secondes"]
# secondes sans enregistrement : le client attendait une réponse, aucune transaction validée -> 0
vus = {q["t"] for q in P}
P = sorted(P + [{"t": t, "ok": 0} for t in range(max(vus) + 1) if t not in vus], key=lambda q: q["t"])
ev = charger("panne_crdb_evenements.json")
fig, ax = plt.subplots(figsize=(7.0, 2.6))
ts = [s["t"] for s in P]
ax.plot(ts, [s["ok"] for s in P], color=BLEU, lw=1.6, marker="o", ms=2.2)
phases = [(0, 40, "3 nœuds"), (40, 80, "2 nœuds\n(crdb3 arrêté)"), (80, 110, "1 nœud :\nplus de majorité"),
          (110, 130, "2 nœuds"), (130, max(ts) + 1, "3 nœuds")]
for a, z, txt in phases:
    if txt.startswith("1 nœud"):
        ax.axvspan(a, z, color=GRILLE, zorder=0)
    ax.text((a + z) / 2, 178, txt, ha="center", va="top", fontsize=7.5, color=TEXTE2)
for e in ev[1:]:
    ax.axvline(e["t_s"], color=GRIS, lw=0.8, ls="--")
ax.text(98, 45, "client bloqué,\naucune écriture\nvalidée", ha="center", fontsize=7.5)
ax.set_ylim(0, 180)
ax.set_xlim(0, max(ts) + 1)
ax.set_xlabel("secondes depuis le début de la charge")
ax.set_ylabel("transactions validées / s")
ax.set_title("CockroachDB, 3 nœuds, sous charge : arrêt de 1 puis 2 nœuds")
sauver(fig, "panne_crdb.png")
