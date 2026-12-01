FROM spark:4.1.4-scala2.13-java17-python3-ubuntu

USER root
RUN PIP_BREAK_SYSTEM_PACKAGES=1 python3 -m pip install --no-cache-dir psycopg2-binary==2.9.13 \
    && mkdir -p /data/lake /data/checkpoints /home/spark/.ivy2 \
    && chown -R spark:root /data/lake /data/checkpoints /home/spark

USER spark
WORKDIR /opt/spark
