## Auteur
- Nom : BENEL
- Prénom : LOUIS
- Formation : MIA
- Date : 13/04
## Prérequis
- Docker Desktop >= 4.0
- Docker Compose >= 2.0
- Python >= 3.11 (pour les tests locaux)
## Instructions de déploiement
### 1. Démarrage de la stack

cp .env.example .env
docker compose up -d

### 2. Configuration des connexions et variables Airflow

Dans l'UI Airflow (Admin -> Connections), créer la connexion suivante :
- Connection Id: postgres_ars
- Connection Type Postgres
- Host: postgres-ars
- Schema: ars_epidemio
- Login: postgres
- Password : postgres
- Port : 5432

Créer les variables suivantes (Admin -> Variables) :
- archive_base_path = /data/ars
- seuil_alerte_zscore = 1.5
- seuil_urgence_zscore = 3.0

Initialiser les permissions du volume de données :
docker exec -u root tp4-airflow-worker-1 bash -c "mkdir -p /data/ars/raw /data/ars/indicateurs /data/ars/rapports && chown -R 50000:0 /data/ars && chmod -R 775 /data/ars"

### 3. Démarrage du pipeline

- Dans l'UI Airflow, activer le DAG 'ars_epidemio_dag'
- Déclencher un run manuel  en choisissant une date d'exécution correspondant à une semaine disponible dans le dataset (ex: 08/04/2024)
- Suivre l'avancement dans la vue Graph ou via :


## Architecture des données

Le schéma PostgreSQL (ars_epidemio) contient 4 tables principales :

- syndromes : table de référence (GRIPPE, GEA) avec seuils et durée infectieuse
- departements : table de référence des 13 départements d'Occitanie
- donnees_hebdomadaires : valeur IAS agrégée par semaine ISO et syndrome, avec seuils saisonniers et nombre de jours de données
- indicateurs_epidemiques : z-score, R0 estimé, statut (NORMAL/ALERTE/URGENCE) calculés à partir des données hebdomadaires
- rapports_ars : rapport JSON final généré chaque semaine, stocké en base et sur volume Docker

Les données brutes sont partitionnées sur le volume /data/ars/raw/{année}/{semaine}/ pour permettre la rejouabilité.


## Décisions techniques


## Difficultés rencontrées et solutions

- les colonnes Loc_Reg91 et Loc_Reg73 sont NA pour les semaines récentes (post-2025). 
