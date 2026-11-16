#!/usr/bin/env bash
# Usage: bash run_mapreduce.sh [BUCKET] [1|10]
set -euo pipefail
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
BUCKET=${1:-${LT_BUCKET:-living-temps-226-data}}
SCALE=${2:-1}
[[ "$SCALE" == 1 || "$SCALE" == 10 ]] || { echo 'Scale must be 1 or 10' >&2; exit 2; }
BASE=${LT_BASE:-gs://$BUCKET/us}
BASE=${BASE%/}
REDUCERS=${LT_REDUCERS:-8}
[[ "$REDUCERS" =~ ^[1-9][0-9]*$ ]] || { echo 'Reducers must be positive' >&2; exit 2; }
JAR=${HADOOP_STREAMING_JAR:-}
if [[ -z "$JAR" ]]; then
  shopt -s nullglob
  jars=(/usr/lib/hadoop-mapreduce/hadoop-streaming*.jar "${HADOOP_HOME:-/nonexistent}"/share/hadoop/tools/lib/hadoop-streaming*.jar)
  ((${#jars[@]})) || { echo 'Set HADOOP_STREAMING_JAR to the streaming jar' >&2; exit 2; }
  JAR=${jars[0]}
fi
[[ -f "$JAR" ]] || { echo "Missing jar: $JAR" >&2; exit 2; }
INPUT="$BASE/mr/input_${SCALE}x"
OUTPUT="$BASE/mr/output_${SCALE}x"
hadoop fs -test -e "$INPUT"
# Hadoop deliberately refuses an existing output. Never silently delete results.
OPTIONS=()
if [[ ${LT_LOCAL:-0} == 1 ]]; then
  LOCAL_TMP=$(mktemp -d "${TMPDIR:-/tmp}/lt-mapreduce.XXXXXX")
  trap 'rm -rf -- "$LOCAL_TMP"' EXIT
  OPTIONS+=(-D mapreduce.framework.name=local -D fs.defaultFS=file:///
            -D "hadoop.tmp.dir=$LOCAL_TMP"
            -D "mapreduce.cluster.local.dir=$LOCAL_TMP/mapred")
fi
START=$(date +%s)
hadoop jar "$JAR" "${OPTIONS[@]}" \
  -D "mapreduce.job.reduces=$REDUCERS" \
  -D "mapreduce.job.name=lt-rolling-${SCALE}x" \
  -D stream.reduce.output.field.separator=, \
  -D mapreduce.output.textoutputformat.separator=, \
  -files "$SCRIPT_DIR/mapper.py,$SCRIPT_DIR/reducer.py" \
  -mapper 'python3 mapper.py' -reducer 'python3 reducer.py' \
  -input "$INPUT/part-*" -output "$OUTPUT"
SECONDS_ELAPSED=$(( $(date +%s) - START ))
printf '{"engine":"hadoop","scale":%s,"seconds":%s,"reducers":%s}\n' "$SCALE" "$SECONDS_ELAPSED" "$REDUCERS"
