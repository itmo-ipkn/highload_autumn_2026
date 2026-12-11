#!/usr/bin/env bash
# Hadoop Streaming job: events per type + sum(amount).
#
#   COMBINER=off  -> mapper | reducer
#   COMBINER=on   -> mapper | combiner | reducer
#
# The scripts are mounted read-only at /opt/stream and are passed through the
# distributed cache; the interpreter inside apache/hadoop:3.4.1 is Python 2.7,
# which is why they are invoked as `python <script>` instead of relying on the
# executable bit that would be lost on a Windows-mounted file.
#
# Generic options (-D, -files) must come BEFORE the streaming options: the
# streaming parser rejects them when they are mixed after -input/-mapper, and
# it has no -jobname option at all, so the job name is set with the generic
# -D mapred.job.name.
set -euo pipefail

INPUT="${INPUT:-/data/events.csv}"
OUTPUT="${OUTPUT:?OUTPUT must be set}"
COMBINER="${COMBINER:-off}"
JAR=/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.1.jar

cd /opt/stream

FILES=(-files mapper.py,reducer.py)
STREAM=(-input "$INPUT" -output "$OUTPUT"
        -mapper "python mapper.py" -reducer "python reducer.py")
if [ "$COMBINER" = "on" ]; then
  FILES=(-files mapper.py,combiner.py,reducer.py)
  STREAM+=(-combiner "python combiner.py")
fi

hdfs dfs -rm -R -f "$OUTPUT" > /dev/null 2>&1 || true

echo "\$ hadoop jar $JAR -D mapred.job.name=hw3-streaming-${NAME:-job} ${FILES[*]} ${STREAM[*]}"
hadoop jar "$JAR" -D mapred.job.name=hw3-streaming-${NAME:-job} "${FILES[@]}" "${STREAM[@]}"

echo
echo "== output: $OUTPUT/part-00000 =="
hdfs dfs -cat "$OUTPUT/part-00000"
