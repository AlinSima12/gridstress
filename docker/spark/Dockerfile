FROM spark:4.1.4-scala2.13-java17-python3-ubuntu

USER root
COPY --from=ghcr.io/astral-sh/uv:0.11.28 /uv /usr/local/bin/uv
COPY pyproject.toml uv.lock /opt/gridstress/
RUN uv sync --project /opt/gridstress --locked --group runtime --no-python-downloads --no-cache \
    && mkdir -p /data/lake /data/checkpoints /home/spark/.ivy2 \
    && chown -R spark:root /data/lake /data/checkpoints /home/spark
ENV PATH="/opt/gridstress/.venv/bin:${PATH}" \
    PYSPARK_PYTHON="/opt/gridstress/.venv/bin/python"

USER spark
WORKDIR /opt/spark
