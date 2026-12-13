
# Image Python de base
FROM python:3.13-slim

# Configuration de Python
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app

# Répertoire de travail
WORKDIR /app

# Installation des dépendances Python
COPY requirements.txt .

RUN python -m pip install --no-cache-dir -r requirements.txt

# Copie du code source
COPY src/ ./src/

# Copie des données historiques
COPY data/raw/ ./data/raw/

# Copie des tests
COPY tests/ ./tests/

# Port du dashboard Streamlit
EXPOSE 8501

# Commande par défaut
CMD ["python", "-m", "src.streaming.consumer"]
