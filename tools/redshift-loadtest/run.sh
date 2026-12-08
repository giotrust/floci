#!/bin/bash
# Usage: PGPASSWORD=... ./run.sh --host 172.18.0.7 --port 7100 --label proxy [--clients 8 --ops 100 --copies 5]
cd "$(dirname "$0")"
exec docker run --rm --net host -e PGPASSWORD -v "$PWD":/w -w /w python:3.12-slim \
  sh -c 'pip install -q --root-user-action=ignore "psycopg[binary]==3.2.3" boto3==1.35.90 && python redshift_load.py "$@"' sh "$@"
