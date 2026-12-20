#!/bin/bash

set -eou pipefail

GENERATION_REQUEST="${GENERATION_ENABLED:-no}"

mkdir -p /data

if [ "$GENERATION_REQUEST" == "yes" ]; then
    echo "File generation started..."

    if [ -f "/data/output.csv" ]; then
        echo "Deleting old file..."
        rm -f /data/output.csv
    fi

    python3 event_generator.py
    mv output.csv /data/output.csv
    echo "File generated."
else
    echo "File generation is not requested, skipping..."
fi

if [ -f "/data/output.csv" ]; then
    echo "Upload file..."
    hdfscli upload --alias=prod /data/output.csv /data/output.csv
    echo "Upload completed."
else
    echo "File does not exists, aborting..."
fi
