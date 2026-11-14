""" Report figures, saved to us/figures/.

Reads only CSVs from results/, so no Spark job runs here.
Needs: atlas_2km.csv (step 6), validation_lab.csv (step 12), sketch_vs_exact.csv (step 9)
"""
import matplotlib
matplotlib.use("Agg")                       # no screen needed when run as a script
import matplotlib.pyplot as plt
from common import *


def atlas_ranges(atlas):
    top = atlas.sort_values(["group", "p50"]).tail(40)
    fig, ax = plt.subplots(figsize=(8, 0.32 * len(top) + 1.5))
    ax.hlines(top.species, top.p05, top.p95,
              colors=top.group.map({"fish": "#2A7F8F", "plant": "#3F7D4E"}), linewidth=5)
    ax.plot(top.p50, top.species, "o", color="black", markersize=4)
    for _, r_ in top.iterrows():
        ax.text(r_.p95 + 0.3, r_.species, f"n={r_.n_records}" + ("" if r_.atlas_level == "strict" else " *"),
                va="center", fontsize=8, color="gray")
    ax.set_xlabel("Water temperature (°C): bar = 5th to 95th percentile, dot = median.  * preliminary")
    ax.set_title("Observed water temperatures by species (2 km match)")
    plt.tight_layout(); save_fig("fig_atlas_ranges.png"); plt.close(fig)


def field_vs_lab(v):
    s_ = v[v.n_records >= 5]
    fig, ax = plt.subplots(figsize=(5.5, 5.5))
    ax.scatter(s_.lab_ctmax_c, s_.p95, s=15 + 4 * np.sqrt(s_.n_records), alpha=0.7)
    for _, r_ in s_.iterrows():
        parts = r_.species.split()
        ax.annotate(parts[0][0] + ". " + parts[1], (r_.lab_ctmax_c, r_.p95), fontsize=7,
                    xytext=(3, 3), textcoords="offset points")
    ax.plot([10, 42], [10, 42], "--", color="gray", label="field = lab")
    ax.set_xlim(10, 42); ax.set_ylim(10, 42)
    ax.set_xlabel("Lab CTmax (°C)"); ax.set_ylabel("Field 95th percentile (°C)")
    ax.set_title("Field vs lab upper limits"); ax.legend()
    plt.tight_layout(); save_fig("fig_field_vs_lab.png"); plt.close(fig)


def sketch_error(sketch):
    sk = sketch[sketch.method == "percentile_approx"]
    fig, ax = plt.subplots(figsize=(5, 3.4))
    ax.plot(sk.setting.astype(float), sk.mae_p95, "o-", label="95th pct")
    ax.plot(sk.setting.astype(float), sk.mae_p05, "s--", label="5th pct")
    ax.set_xscale("log"); ax.set_ylim(bottom=0)
    ax.set_xlabel("percentile_approx accuracy"); ax.set_ylabel("mean abs. error (°C)")
    ax.set_title("Sketch error vs exact"); ax.legend()
    plt.tight_layout(); save_fig("fig_sketch_error.png"); plt.close(fig)


def main():
    for name, fn in [("atlas_2km.csv", atlas_ranges), ("validation_lab.csv", field_vs_lab),
                     ("sketch_vs_exact.csv", sketch_error)]:
        if exists(f"{P['results']}/{name}"):
            fn(read_csv(name)); print(f"made figure from {name}")
        else:
            print(f"skipped figure: {name} not found")
    print("figures:", [p_.split("/")[-1] for p_ in fs.ls(P["figures"].replace("gs://", ""))])


if __name__ == "__main__":
    main()
