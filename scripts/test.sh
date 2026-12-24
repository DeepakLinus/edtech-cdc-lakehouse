#!/usr/bin/env bash
# Run the unit tests inside the same Spark image that the jobs use.
set -euo pipefail
docker run --rm --user 0 --entrypoint bash \
  -v "$PWD:/repo:ro" -w /repo \
  -e PIP_BREAK_SYSTEM_PACKAGES=1 \
  -e PYTHONDONTWRITEBYTECODE=1 \
  -e PYTHONPATH=/repo/spark/jobs:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
  spark:3.5.8-scala2.12-java17-python3-ubuntu \
  -c "pip install -q 'pytest>=8,<10' && pytest -p no:cacheprovider tests"
