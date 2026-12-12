#!/bin/bash
mkdir -p /data
chown -R hadoop:hadoop /data
exec runuser -u hadoop -- "$@"
