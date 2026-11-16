#standalone Dataproc/local setup; no Colab authentication side effects
import argparse
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window


def arguments(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument('scale', type=int, choices=(1, 10), nargs='?', default=1)
    parser.add_argument('--base', default=os.environ.get('LT_BASE',
                        'gs://' + os.environ.get('LT_BUCKET', 'living-temps-226-data') + '/us'))
    parser.add_argument('--input', help='Daily Parquet input; default BASE/temp_daily')
    parser.add_argument('--overwrite', action='store_true')
    return parser


def session(name):
    # Dataproc supplies the GCS connector and credentials. Local runs use file paths.
    return SparkSession.builder.appName(name).config('spark.sql.session.timeZone', 'UTC').getOrCreate()


def daily(spark, args):
    d = (spark.read.parquet(args.input or f'{args.base}/temp_daily')
         .withColumn('site_id', F.col('site_id').cast('string'))
         .withColumn('date', F.to_date('date'))
         .withColumn('temp_mean_c', F.col('temp_mean_c').cast('double')))
    invalid = (F.col('site_id').isNull() | (F.col('site_id') == '') |
               F.col('site_id').rlike('[|,\\t\\r\\n]') | F.col('date').isNull() |
               F.isnan('temp_mean_c') | (F.abs(F.col('temp_mean_c')) == float('inf')))
    if d.where(invalid).limit(1).count():
        raise ValueError('Invalid site/date or non-finite temperature in daily input')
    if d.groupBy('site_id', 'date').count().where('count > 1').limit(1).count():
        raise ValueError('Daily input must have one row per site_id/date')
    if args.scale > 1:
        d = (d.crossJoin(spark.range(args.scale).withColumnRenamed('id', '_copy'))
             .withColumn('site_id', F.concat('site_id', F.lit('_c'), F.col('_copy'))).drop('_copy'))
    return d


def rolling(d):
    d = d.withColumn('_dn', F.datediff('date', F.lit('1970-01-01')))
    for days in (7, 30):
        w = Window.partitionBy('site_id').orderBy('_dn').rangeBetween(1-days, 0)
        d = (d.withColumn(f't{days}_mean_c', F.avg('temp_mean_c').over(w))
             .withColumn(f'n_days_{days}', F.count('temp_mean_c').over(w)))
    if 'approval' in d.columns:
        d = d.withColumn('approved', F.col('approval') == 'Approved')
    return d.drop('_dn').withColumn('year', F.year('date'))
