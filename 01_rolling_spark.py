"""Spark benchmark matching the Hadoop input; keeps benchmark outputs separate."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent / 'mapreduce'))
import json
import time
from shared import arguments, session, daily, rolling


def main():
    parser = arguments(__doc__)
    parser.add_argument('--output', help='Override benchmark Parquet destination (e.g. curated/temp_rolling)')
    args = parser.parse_args()
    spark = session('lt-rolling-benchmark')
    try:
        d = daily(spark, args)
        rows = d.count()
        out = args.output or f'{args.base}/mr/spark_rolling_{args.scale}x'
        start = time.perf_counter()
        rolling(d).write.mode('overwrite' if args.overwrite else 'errorifexists').partitionBy('year').parquet(out)
        print(json.dumps(dict(engine='spark', scale=args.scale, rows=rows,
                              seconds=time.perf_counter()-start, output=out)))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
