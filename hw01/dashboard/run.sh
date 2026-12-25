#!/bin/sh
set -eu
exec java -Xmx96m -cp '/app/classes:/app/lib/*' itmo.highload.tools.Dashboard
