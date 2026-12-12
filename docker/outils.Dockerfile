# Conteneur « outils » : vérification des données et producteur Kafka (Python)
FROM python:3.11-slim
RUN pip install --no-cache-dir pandas==2.2.3 confluent-kafka==2.6.1
WORKDIR /projet
