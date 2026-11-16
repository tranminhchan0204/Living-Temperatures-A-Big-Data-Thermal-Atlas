#fail on missing/duplicate keys, either day count or mean error
import json
from shared import arguments, session, F


def compare(sp, mr, tolerance=0.000051):
    keys = ['site_id', 'date']
    totals = [sp.count(), mr.count()]
    if not totals[0] or totals[0] != totals[1]:
        raise ValueError(f'Empty input or unequal row counts: {totals}')
    for frame in (sp, mr):
        if frame.where(F.col('site_id').isNull() | F.col('date').isNull()).limit(1).count():
            raise ValueError('Null comparison key')
        if frame.groupBy(*keys).count().where('count > 1').limit(1).count():
            raise ValueError('Duplicate comparison key')
    joined = sp.withColumn('_sp', F.lit(1)).join(mr.withColumn('_mr', F.lit(1)), keys, 'full')
    bad = F.col('_sp').isNull() | F.col('_mr').isNull()
    metrics = []
    for days in (7, 30):
        a, b = F.col(f't{days}_mean_c'), F.col(f'mr_t{days}')
        bad = (bad | ~F.col(f'n_days_{days}').eqNullSafe(F.col(f'mr_n{days}')) |
               (a.isNull() != b.isNull()) | F.isnan(a) | F.isnan(b) |
               (F.coalesce(F.abs(a-b), F.lit(0.0)) > tolerance))
        metrics.append(F.max(F.abs(a-b)).alias(f'max_diff_{days}day'))
    result = joined.agg(*metrics, F.sum(F.when(bad, 1).otherwise(0)).alias('mismatched_rows')).first().asDict()
    result.update(spark_rows=totals[0], mapreduce_rows=totals[1])
    if result['mismatched_rows']:
        raise ValueError(json.dumps(result))
    return result


def main():
    parser = arguments(__doc__)
    parser.add_argument('--spark-output')
    args = parser.parse_args()
    spark = session('lt-mr-compare')
    try:
        mr = (spark.read.option('mode', 'FAILFAST')
              .schema('site_id string, date date, mr_t7 double, mr_n7 long, mr_t30 double, mr_n30 long')
              .csv(f'{args.base}/mr/output_{args.scale}x/part-*'))
        sp = spark.read.parquet(args.spark_output or f'{args.base}/mr/spark_rolling_{args.scale}x')
        print(json.dumps(compare(sp, mr), sort_keys=True))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
