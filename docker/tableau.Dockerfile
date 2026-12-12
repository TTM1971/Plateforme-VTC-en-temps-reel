# Conteneur « tableau » : tableau de bord Streamlit qui lit MongoDB
FROM python:3.11-slim
RUN pip install --no-cache-dir streamlit==1.40.2 pymongo==4.11.3 pandas==2.2.3 plotly==5.24.1
WORKDIR /projet/tableau
EXPOSE 8501
