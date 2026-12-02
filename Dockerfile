# syntax=docker/dockerfile:1
FROM apache/airflow:3.2.2 AS node-source
USER root
ARG TARGETARCH
RUN test "$TARGETARCH" = amd64
ADD --checksum=sha256:4f2b175a6d53a5c617a80dba2676238a0688cef28c6da4eba35c7d844e66fcfb https://nodejs.org/dist/v24.22.3/node-v24.22.3-linux-x64.tar.xz /tmp/node.tar.xz
RUN python - <<'PY'
import shutil
import tarfile
from pathlib import Path

target = Path('/usr/local/bin/node')
with tarfile.open('/tmp/node.tar.xz', 'r:xz') as archive:
    with archive.extractfile('node-v24.22.3-linux-x64/bin/node') as source:
        with target.open('wb') as output:
            shutil.copyfileobj(source, output)
target.chmod(0o755)
PY

FROM apache/airflow:3.2.2
COPY --from=node-source /usr/local/bin/node /usr/local/bin/node
COPY --chown=airflow:root requirements.txt /opt/airflow/jammy-replay/requirements.txt
COPY --chown=airflow:root requirements-settlement.txt /opt/airflow/jammy-replay/requirements-settlement.txt
RUN python -m pip install --no-cache-dir --no-deps -r /opt/airflow/jammy-replay/requirements.txt \
    && python -c 'import pyarrow.parquet' \
    && test "$(node --version)" = v24.22.3
RUN python -m pip install --no-cache-dir -r /opt/airflow/jammy-replay/requirements-settlement.txt \
    && python -m pip check
COPY --chown=airflow:root dags/ /opt/airflow/dags/
COPY --chown=airflow:root jammy_b1_settlement/ /opt/airflow/jammy-b1/jammy_b1_settlement/
COPY --chown=airflow:root tools/ /opt/airflow/jammy-replay/tools/
COPY --chown=airflow:root fixtures/synthetic/ /opt/airflow/jammy-replay/fixtures/synthetic/
ENV B1_TEST_ROOT=/opt/airflow/logs/jammy-b1-replay \
    B1_TEST_TOOLS=/opt/airflow/jammy-replay/tools/local-run \
    B1_TEST_FIXTURE=/opt/airflow/jammy-replay/fixtures/synthetic \
    PYTHONPATH=/opt/airflow/jammy-b1
