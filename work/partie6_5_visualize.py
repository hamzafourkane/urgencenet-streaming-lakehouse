"""UrgenceNet.ma - Partie 6 (étape 5) : figure du sous-graphe des transferts internes d'un groupe hospitalier.

  docker exec jupyter-pyspark python /home/jovyan/work/partie6_5_visualize.py --group GHT-Sud
"""
import argparse
import math
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx
import pandas as pd
from matplotlib.lines import Line2D

EXPORT = Path(__file__).resolve().parent / "partie6_export"
INK, MUTED, EDGE = "#191919", "#666666", "#c2c2c2"
BLUE, ORANGE, GREY = "#257de0", "#f47230", "#9a9a9a"
SHARE = 0.20  # même seuil que la règle R2


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--group", default="GHT-Sud")
    args = parser.parse_args()
    nodes = pd.read_csv(EXPORT / "facility_metrics.csv").query("hospital_group == @args.group").set_index("id")
    links = pd.read_csv(EXPORT / "transfer_links.csv")
    links = links[links.src.isin(nodes.index) & links.dst.isin(nodes.index)]

    g = nx.DiGraph()
    g.add_nodes_from(nodes.sort_values("pagerank", ascending=False).index)
    g.add_weighted_edges_from(links[["src", "dst", "transferts"]].itertuples(index=False))

    def unusual(n):
        return nodes.part_recue[n] >= SHARE and nodes.facility_type[n] != "CHU"

    def color(n):
        return ORANGE if unusual(n) else BLUE if nodes.facility_type[n] == "CHU" else GREY

    core = [n for n in g if color(n) != GREY]
    outer = [n for n in g if n not in core]
    pos = {}
    for ring, radius, shift in ((core, 0.42, math.pi / 2), (outer, 1.0, math.pi / 2 + math.pi / len(outer))):
        for i, n in enumerate(ring):
            a = shift - 2 * math.pi * i / len(ring)
            pos[n] = (1.35 * radius * math.cos(a), radius * math.sin(a))
    size = {n: 500 + 1000 * nodes.pagerank[n] for n in g}

    fig, ax = plt.subplots(figsize=(11, 8), dpi=160)
    order = list(g)
    for flagged in (False, True):
        es = [(u, v) for u, v in g.edges if unusual(v) == flagged]
        nx.draw_networkx_edges(g, pos, edgelist=es, ax=ax, nodelist=order, node_size=[size[n] for n in order],
                               width=[0.5 + 0.35 * g[u][v]["weight"] for u, v in es], arrowsize=10,
                               edge_color=ORANGE if flagged else EDGE, alpha=0.9 if flagged else 0.8,
                               connectionstyle="arc3,rad=0.09")
    nx.draw_networkx_nodes(g, pos, ax=ax, nodelist=order, node_size=[size[n] for n in order],
                           node_color=[color(n) for n in order], edgecolors="white", linewidths=2)
    for n in g:
        drop = math.sqrt(size[n] / math.pi) + 4
        ax.annotate(f"{nodes.name[n]}\n{nodes.recus[n]} reçus · PageRank {nodes.pagerank[n]:.2f}", pos[n],
                    xytext=(0, -drop), textcoords="offset points", ha="center", va="top", fontsize=8.5, color=INK,
                    bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.85), zorder=10)
    top = max(g, key=lambda n: nodes.recus[n])
    fig.suptitle(f"{args.group} : {nodes.name[top]} reçoit {nodes.part_recue[top] * 100:.1f} % des transferts du groupe"
                 .replace(".", ",", 1), x=0.04, ha="left", fontsize=14, fontweight="bold", color=INK)
    ax.set_title(f"Transferts internes ({int(links.transferts.sum())}), données synthétiques. Taille du cercle : PageRank ; "
                 "épaisseur de la flèche : nombre de transferts.", loc="left", fontsize=9.5, color=MUTED)
    ax.legend(handles=[Line2D([], [], marker="o", ls="", ms=10, color=c, label=t) for c, t in (
        (BLUE, "CHU"), (ORANGE, f"Non-CHU recevant au moins {SHARE:.0%} des transferts".replace("%", " %")),
        (GREY, "Autre établissement"))], loc="lower center", bbox_to_anchor=(0.5, -0.06), ncol=3, frameon=False,
        fontsize=9, labelcolor=MUTED)
    ax.margins(0.12)
    ax.axis("off")
    out = EXPORT.parent / f"partie6_graphe_{args.group}.png"
    fig.savefig(out, bbox_inches="tight", facecolor="white")
    print("Figure :", out)


if __name__ == "__main__":
    main()
