#export identical 1x/10x gauge-day inputs for Hadoop Streaming
from shared import arguments, session, daily


def main():
    args = arguments(__doc__).parse_args()
    spark = session('lt-mr-export')
    try:
        d = daily(spark, args).select('site_id', 'date', 'temp_mean_c')
        out = f'{args.base}/mr/input_{args.scale}x'
        d.write.mode('overwrite' if args.overwrite else 'errorifexists').option('header', False).csv(out)
        print(f'Exported {d.count()} rows to {out}')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
