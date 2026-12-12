# Image Spark du projet : Spark 4.2.1 (même version que les labos) + pilotes Python
FROM apache/spark:4.2.1-python3
USER root
# tzdata : fuseau horaire local (America/Toronto) ; numpy : MLlib ; pymongo : écriture dans MongoDB
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m pip install --no-cache-dir numpy==2.2.6 pymongo==4.11.3
ENV PATH=/opt/spark/bin:${PATH}
WORKDIR /projet
