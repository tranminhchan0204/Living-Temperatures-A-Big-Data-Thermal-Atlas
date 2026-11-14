"""Run the steps in order inside one Python process, so they share one Spark session.

  python run_all.py                 # every step
  python run_all.py 6 8 12 13       # only these steps (their inputs must already be in the bucket)
  python run_all.py --cleanup       # every step, then delete tmp_candidates/

A step's own options (e.g. 02 --rebuild, 07 map_res) are used when you run that file directly.
"""
import glob, os, runpy, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

STEPS = sorted(glob.glob(os.path.join(HERE, "[0-9][0-9]_*.py")))
args = [a for a in sys.argv[1:] if not a.startswith("--")]
wanted = {int(a) for a in args}
cleanup = "--cleanup" in sys.argv
sys.argv = sys.argv[:1]                       # don't pass run_all's options to the steps

for path in STEPS:
    num = int(os.path.basename(path)[:2])
    if wanted and num not in wanted:
        continue
    print(f"\n========== {os.path.basename(path)} ==========")
    t0 = time.time()
    runpy.run_path(path, run_name="__main__")
    print(f"---------- done in {time.time() - t0:.0f} s")

if cleanup:
    from common import fs, P
    if fs.exists(P["candidates"].replace("gs://", "")):
        fs.rm(P["candidates"].replace("gs://", ""), recursive=True)
        print("deleted tmp_candidates/")
