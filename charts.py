import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

COLORS = {"Substring baseline": "#8a8f98", "BM25": "#4c78a8", "BM25 + synonyms": "#f58518"}


def _clean(ax):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.grid(axis="y", alpha=0.25)
    ax.set_axisbelow(True)


def plot_eval(summary, path):
    metrics = ["P@5", "P@10", "P@20", "MAP"]
    systems = list(summary)
    x = np.arange(len(metrics))
    w = 0.8 / len(systems)
    fig, ax = plt.subplots(figsize=(8, 4.5), dpi=150)
    for i, s in enumerate(systems):
        vals = [summary[s][m] for m in metrics]
        bars = ax.bar(x + i * w - 0.4 + w / 2, vals, w, label=s, color=COLORS.get(s))
        for b, v in zip(bars, vals):
            ax.text(b.get_x() + b.get_width() / 2, v + 0.01, f"{v:.2f}", ha="center", fontsize=8)
    ax.set_xticks(x, metrics)
    ax.set_ylim(0, 1.12)
    ax.set_ylabel("score (36 queries ka average)")
    ax.set_title("Retrieval quality: Precision@K and MAP")
    ax.legend(frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.08), ncol=3)
    _clean(ax)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def plot_latency(latency, path):
    fig, ax = plt.subplots(figsize=(6, 3.5), dpi=150)
    names = list(latency)
    vals = [latency[n] for n in names]
    bars = ax.barh(names, vals, color=[COLORS.get(n) for n in names])
    for b, v in zip(bars, vals):
        ax.text(v + 0.05, b.get_y() + b.get_height() / 2, f"{v:.1f} ms", va="center", fontsize=9)
    ax.set_xlabel("avg latency per query, top-10 (ms)")
    ax.set_title("Query latency (10k postings)")
    ax.set_xlim(0, max(vals) * 1.25)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def plot_top_skills(top_df, path):
    d = top_df.sort_values("demand")
    fig, ax = plt.subplots(figsize=(7, 5), dpi=150)
    ax.barh(d["skill"], d["demand"], color="#4c78a8")
    ax.set_xlabel("postings jisme skill maangi gayi")
    ax.set_title("Top in-demand skills (MapReduce output)")
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def plot_location_heatmap(demand_df, path, n_skills=12):
    top = demand_df.groupby("skill")["demand"].sum().nlargest(n_skills).index
    pv = demand_df[demand_df["skill"].isin(top)].pivot(index="location", columns="skill", values="demand").fillna(0)
    pv = pv[top]
    # normalize each row by its total postings-skill count to remove the effect of location size
    share = pv.div(pv.sum(axis=1), axis=0)
    fig, ax = plt.subplots(figsize=(9, 4.8), dpi=150)
    im = ax.imshow(share.values, cmap="Blues", aspect="auto")
    ax.set_xticks(range(len(share.columns)), share.columns, rotation=40, ha="right")
    ax.set_yticks(range(len(share.index)), share.index)
    for i in range(share.shape[0]):
        for j in range(share.shape[1]):
            ax.text(j, i, int(pv.values[i, j]), ha="center", va="center", fontsize=7,
                    color="white" if share.values[i, j] > share.values.max() * 0.6 else "#222")
    ax.set_title("Location-wise skill demand (cell = job count, colour = us location me share)")
    fig.colorbar(im, ax=ax, fraction=0.03)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)
