# Dockerfile pour l'application Alb'Air
FROM python:3.11-slim

# Métadonnées
LABEL maintainer="Alb'Air Team"
LABEL description="Real-time flight tracking pipeline with Kafka, Snowflake, and Streamlit"

# Variables d'environnement pour Python
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# Installer netcat et curl pour healthchecks
RUN apt-get update && \
    apt-get install -y --no-install-recommends netcat-openbsd curl && \
    rm -rf /var/lib/apt/lists/*

# Créer le répertoire de travail
WORKDIR /app

# Copier les fichiers de dépendances
COPY requirements.txt .

# Installer les dépendances Python
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# Copier tout le code source
COPY . .

# Copier et rendre exécutable l'entrypoint
COPY docker-entrypoint.sh /docker-entrypoint.sh
RUN chmod +x /docker-entrypoint.sh

# Exposer le port Streamlit
EXPOSE 8501

# Commande de démarrage
ENTRYPOINT ["/docker-entrypoint.sh"]

