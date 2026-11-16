#!/usr/bin/env python3
#run both engines at 1x and 10x and record measured, then need validat results
import argparse
import csv
import json
import os
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', default=os.environ.get('LT_BASE', 'gs://' + os.environ.get('LT_BUCKET', 'living-temps-226-data') + '/us'))
    parser.add_argument('--input', help='Daily Parquet input override')
    parser.add_argument('--results', default='results/mapreduce')
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    results = Path(args.results).resolve()
    results.mkdir(parents=True, exist_ok=True)
    table = results / 'spark_vs_mapreduce.csv'
    if table.exists():
        raise SystemExit(f'Results already exist: {table}; choose a new --results directory')
    env = dict(os.environ, LT_BASE=args.base)

    def run(name, command):
        log = results / f'{name}.log'
        print(f'Running {name}; log: {log}', flush=True)
        with log.open('w') as out:
            subprocess.run(command, stdout=out, stderr=subprocess.STDOUT, env=env, check=True)
        records = []
        for line in log.read_text().splitlines():
            if line.startswith('{'):
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
        return records[-1] if records else None

    with table.open('x', newline='') as out:
        fields = ['scale', 'rows', 'spark_seconds', 'hadoop_seconds', 'hadoop_over_spark',
                  'max_diff_7day', 'max_diff_30day', 'mismatched_rows']
        writer = csv.DictWriter(out, fieldnames=fields)
        writer.writeheader()
        out.flush()
        for scale in (1, 10):
            common = [str(scale), '--base', args.base]
            if args.input:
                common += ['--input', args.input]
            run(f'export_{scale}x', ['spark-submit', str(root/'export_input.py'), *common])
            sp = run(f'spark_{scale}x', ['spark-submit', str(root.parent/'01_rolling_spark.py'), *common])
            mr = run(f'hadoop_{scale}x', ['bash', str(root/'run_mapreduce.sh'), os.environ.get('LT_BUCKET', 'living-temps-226-data'), str(scale)])
            check = run(f'compare_{scale}x', ['spark-submit', str(root/'compare.py'), str(scale), '--base', args.base])
            writer.writerow(dict(scale=scale, rows=sp['rows'], spark_seconds=sp['seconds'],
                                 hadoop_seconds=mr['seconds'], hadoop_over_spark=mr['seconds']/sp['seconds'],
                                 **{k: check[k] for k in fields[-3:]}))
            out.flush()
    print(f'Validated timing table: {table}')


if __name__ == '__main__':
    main()
