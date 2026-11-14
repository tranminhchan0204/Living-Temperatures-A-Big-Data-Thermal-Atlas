# Living Temperatures: aggregation scripts

The `aggregation_us` notebook split into one script per task. `common.py` holds the shared setup
(sign-in, Spark with the GCS connector, paths, settings, helpers). Each step reads its inputs from
the bucket and writes its outputs back, so a step can be rerun alone once the steps it needs are done.

| Step | File | Owner | Needs | Writes |
|---|---|---|---|---|
| 1 | `01_check_inputs.py` | | raw inputs | `results/usgs_years.csv` |
| 2 | `02_rolling_means.py` | Ana | temp_daily | `temp_rolling/` |
| 3 | `03_clean_gbif.py` | Minh | gbif_raw | `gbif_clean/`, `step_counts_gbif.csv` |
| 4 | `04_spacetime_join.py` | Minh | 2, 3 | `tmp_candidates/`, `matched_*km/`, `step_counts.csv` |
| 5 | `05_lsh_vs_h3.py` | Minh | 3, 4 | `lsh_vs_h3.csv` |
| 6 | `06_atlas.py` | | 4 | `atlas/`, `atlas_all.csv`, `atlas_2km.csv` |
| 7 | `07_hexagon_layer.py` | | 4 | `results/map/hexagons_res4.geojson` |
| 8 | `08_robustness.py` | | 4, 6 | `robustness_distance_approval.csv` |
| 9 | `09_sketches.py` | Ana | temp_daily | `sketch_vs_exact.csv` |
| 10 | `10_sample_size.py` | | 4 | `sample_size_test.csv` |
| 11 | `11_bias_audit.py` | Ana | 4 | `bias_by_state.csv`, `reweighted_p95.csv` |
| 12 | `12_lab_check_thresholds.py` | Minh | 4, 6 | `validation_lab.csv`, `suspicious_records.csv`, `gauge_thresholds/` |
| 13 | `13_figures.py` | | 6, 9, 12 | `figures/*.png` |
| 14 | `14_arcgis_export.py` | | gauges (+12, stream, public layer if present) | `results/map/*.geojson` |

Steps 9 and 1 do not depend on the join, so they can run at any time.

## Running in Colab

```python
!apt-get install openjdk-17-jdk-headless -qq > /dev/null
!pip -q install pyspark==3.5.1 h3 pyarrow gcsfs tdigest scipy
from google.colab import auth; auth.authenticate_user()     # once, in the notebook
%cd /content/living_temps                                   # folder with these files
!python run_all.py                  # all steps in one Spark session
!python 02_rolling_means.py --rebuild
!python run_all.py 6 8 12 13        # rerun a few steps
```

Outside Colab: `gcloud auth application-default login`, then set `LT_GCS_JAR` to the GCS connector jar path.
Files that used to be downloaded with `files.download` are now in `results/map/` in the bucket and in `/tmp`.
