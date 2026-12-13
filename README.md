# Weather Pipeline — Lille

Pipeline de collecte, de traitement, de stockage et de restitution de données météorologiques.

**Formation :** Master 1 Jumeaux Numériques
**Année universitaire :** 2026–2027
**Module :** Bases de Données Relationnelles et NoSQL
**Enseignant :** Massamba GUEYE
**Version :** 1.0
**Auteur :** EDOH Koffi Mawussi

## 1. Présentation du projet

Ce projet consiste à construire un pipeline de données météorologiques complet pour la ville de Lille, en combinant le traitement par lots (batch) et le traitement de flux (streaming).

Les objectifs sont les suivants :

- Collecter des données réelles auprès d'une API publique.
- Constituer un historique météorologique d'au moins 30 jours.
- Collecter périodiquement les conditions météorologiques actuelles.
- Diffuser les mesures à travers Apache Kafka.
- Stocker durablement les mesures dans PostgreSQL.
- Maintenir les dernières valeurs disponibles dans Redis.
- Garantir l'idempotence des traitements et gérer les données invalides.
- Restituer les données dans un tableau de bord Streamlit.
- Permettre le déploiement complet avec Docker Compose.

## 2. Installation et démarrage rapide

### Prérequis

- Git.
- Docker avec Docker Compose v2.
- Une connexion Internet pour télécharger les images et les dépendances lors de la première construction.

Aucune installation locale de Python, PostgreSQL, Kafka ou Redis n'est nécessaire pour utiliser le pipeline conteneurisé.

### Configuration

Après avoir cloné le dépôt GitHub privé, se placer à sa racine.

Sous Windows PowerShell :

```powershell
Copy-Item .env.example .env
```

Sous Linux ou macOS :

```bash
cp .env.example .env
```

Le fichier `.env.example` contient une configuration de démonstration directement utilisable. Le véritable fichier `.env` reste local et n'est pas versionné.

### Démarrage complet

```bash
docker compose up
```

Cette commande démarre les services, initialise les tables PostgreSQL et les topics Kafka, rejoue l'historique fourni, puis lance la collecte périodique Open-Meteo.

Pour un démarrage en arrière-plan :

```bash
docker compose up -d --build
```

Le tableau de bord est accessible à l'adresse :

[http://localhost:8501](http://localhost:8501)

### Vérification

```bash
docker compose ps -a
```

Les services `kafka-init` et `simulation` doivent se terminer avec le code de sortie 0. Les autres services principaux restent actifs.

### Arrêt

```bash
docker compose down
```

Les données PostgreSQL, Kafka et Redis sont conservées dans des volumes Docker persistants.

Attention : l'option `-v` supprime les volumes et leurs données.

## 3. Cadrage

### 3.1. API choisie

L'API retenue est Open-Meteo, une API publique fournissant des données météorologiques issues de modèles numériques.

Elle permet une utilisation gratuite sans clé d'API dans le cadre d'un projet universitaire non commercial.

| Ressource                | URL                                                                                                            |
| ------------------------ | -------------------------------------------------------------------------------------------------------------- |
| Site officiel            | [https://open-meteo.com/](https://open-meteo.com/)                                                             |
| API actuelle             | [https://api.open-meteo.com/v1/forecast](https://api.open-meteo.com/v1/forecast)                               |
| API historique           | [https://archive-api.open-meteo.com/v1/archive](https://archive-api.open-meteo.com/v1/archive)                 |
| Documentation            | [https://open-meteo.com/en/docs](https://open-meteo.com/en/docs)                                               |
| Documentation historique | [https://open-meteo.com/en/docs/historical-weather-api](https://open-meteo.com/en/docs/historical-weather-api) |
| Conditions d'utilisation | [https://open-meteo.com/en/terms](https://open-meteo.com/en/terms)                                             |
| Tarification et quotas   | [https://open-meteo.com/en/pricing](https://open-meteo.com/en/pricing)                                         |

Cette API a été choisie pour sa simplicité d'utilisation, la disponibilité d'un historique, la richesse de ses variables météorologiques et l'absence de données personnelles dans les mesures collectées.

### 3.2. Localisation étudiée

| Paramètre                  | Valeur       |
| -------------------------- | ------------ |
| Ville                      | Lille        |
| Pays                       | France       |
| Latitude                   | 50.6292      |
| Longitude                  | 3.0573       |
| Fuseau horaire d'affichage | Europe/Paris |
| Fuseau horaire de stockage | UTC          |

### 3.3. Variables météorologiques

| Champ                  | Description                                      | Unité |
| ---------------------- | ------------------------------------------------ | ----- |
| `temperature_2m`       | Température à 2 mètres du sol                    | °C    |
| `relative_humidity_2m` | Humidité relative à 2 mètres                     | %     |
| `precipitation`        | Précipitations sur l'intervalle considéré        | mm    |
| `wind_speed_10m`       | Vitesse du vent à 10 mètres                      | km/h  |
| `pressure_msl`         | Pression atmosphérique au niveau moyen de la mer | hPa   |

Les unités utilisées correspondent aux unités par défaut de l'API pour ces variables.

### 3.4. Fréquence de collecte et d'actualisation

L'historique est récupéré avec une résolution horaire.

Les conditions actuelles sont disponibles avec une résolution temporelle de 15 minutes pour la localisation étudiée. La fréquence réelle d'actualisation dépend des modèles météorologiques utilisés.

Les modèles régionaux sont généralement actualisés toutes les 1 à 3 heures, tandis que la plupart des modèles globaux sont actualisés toutes les 6 heures.

Le producteur interroge l'API toutes les 300 secondes, soit toutes les 5 minutes.

La fréquence d'interrogation ne garantit donc pas la disponibilité d'une nouvelle mesure à chaque appel. Plusieurs appels peuvent retourner le même horodatage. Ces répétitions sont prises en charge par les mécanismes d'idempotence.

### 3.5. Limites de débit

Les limites annoncées pour l'offre gratuite d'Open-Meteo sont :

| Période |         Limite |
| ------- | -------------: |
| Minute  |     600 appels |
| Heure   |   5 000 appels |
| Jour    |  10 000 appels |
| Mois    | 300 000 appels |

Avec un intervalle de collecte de 5 minutes, le producteur effectue environ 288 requêtes quotidiennes en fonctionnement nominal, hors nouvelles tentatives et traitements historiques.

Certaines requêtes volumineuses peuvent être comptabilisées comme plusieurs appels par Open-Meteo.

### 3.6. Clé naturelle d'une mesure

La clé naturelle retenue est :

```text
(city, measured_at)
```

Une mesure est identifiée par la ville et son horodatage.

Cette clé permet de distinguer les mesures successives d'une même ville et d'éviter l'insertion de doublons lors des rejeux ou des reprises après panne.

Dans le périmètre actuel, chaque ville correspond à une localisation géographique fixe.

### 3.7. Modélisation PostgreSQL

PostgreSQL constitue le stockage relationnel principal et la source de référence des mesures historiques.

Le schéma complet est disponible dans `src/database/schema.sql`.

#### Table des mesures météorologiques

```sql
CREATE TABLE IF NOT EXISTS weather_measurements (
    city VARCHAR(100) NOT NULL,
    measured_at TIMESTAMPTZ NOT NULL,

    temperature_2m DOUBLE PRECISION,
    relative_humidity_2m DOUBLE PRECISION,
    precipitation DOUBLE PRECISION,
    wind_speed_10m DOUBLE PRECISION,
    pressure_msl DOUBLE PRECISION,

    PRIMARY KEY (city, measured_at),

    CHECK (
        relative_humidity_2m IS NULL
        OR relative_humidity_2m BETWEEN 0 AND 100
    ),
    CHECK (
        precipitation IS NULL
        OR precipitation >= 0
    ),
    CHECK (
        wind_speed_10m IS NULL
        OR wind_speed_10m >= 0
    ),
    CHECK (
        pressure_msl IS NULL
        OR pressure_msl > 0
    )
);
```

La clé primaire composite garantit l'unicité des mesures.

Le type `TIMESTAMPTZ` permet de représenter les instants indépendamment du fuseau horaire d'affichage.

Les valeurs météorologiques peuvent être nulles afin de conserver les mesures partielles. Les contraintes SQL empêchent certaines valeurs physiquement incohérentes.

#### Fonction de calcul de l'empreinte des rejets

```sql
CREATE OR REPLACE FUNCTION weather_rejection_hash(
    payload JSONB,
    reason TEXT
)
RETURNS TEXT
LANGUAGE SQL
IMMUTABLE
STRICT
AS $$
    SELECT encode(
        sha256(
            convert_to(
                payload::text || '|' || reason,
                'UTF8'
            )
        ),
        'hex'
    );
$$;
```

Cette fonction calcule une empreinte SHA-256 à partir du contenu JSON et du motif du rejet.

#### Table des rejets

```sql
CREATE TABLE IF NOT EXISTS weather_rejections (
    id BIGSERIAL PRIMARY KEY,
    raw_measurement JSONB NOT NULL,
    rejection_reason TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    rejection_hash TEXT GENERATED ALWAYS AS (
        weather_rejection_hash(
            raw_measurement,
            rejection_reason
        )
    ) STORED UNIQUE
);
```

Cette table conserve les données invalides détectées lors du traitement historique ainsi que leur motif de rejet.

La contrainte d'unicité sur l'empreinte évite de stocker plusieurs fois un rejet identique.

#### Table de suivi du batch

```sql
CREATE TABLE IF NOT EXISTS weather_batch_state (
    city VARCHAR(100) PRIMARY KEY,
    last_measured_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

Cette table conserve le dernier horodatage complet validé par le traitement historique.

Elle permet de reprendre le chargement à partir de la progression enregistrée, sans télécharger systématiquement l'intégralité de l'historique.

### 3.8. Modélisation Redis

Redis est utilisé comme stockage NoSQL de consultation rapide des dernières conditions météorologiques.

La structure retenue est un hash par ville :

```text
weather:{city}:latest
```

Pour Lille :

```text
weather:Lille:latest
```

Exemple de contenu :

```text
city                  Lille
measured_at           2026-12-12T22:45:00+00:00
temperature_2m        5.8
relative_humidity_2m  95.0
precipitation         0.0
wind_speed_10m        18.4
pressure_msl          1015.9
```

Le hash permet de regrouper les différents indicateurs d'une mesure sous une même clé et de les récupérer avec une seule commande `HGETALL`.

Redis ne conserve pas l'ensemble de l'historique. Celui-ci reste dans PostgreSQL.

Les valeurs manquantes sont représentées par des chaînes vides dans le hash.

### 3.9. Modélisation Kafka

Deux topics sont utilisés :

| Topic                  | Rôle                    | Partitions |
| ---------------------- | ----------------------- | ---------: |
| `weather.measurements` | Mesures météorologiques |          3 |
| `weather.rejections`   | Messages invalides      |          3 |

Le facteur de réplication est fixé à 1, le projet utilise un broker Kafka unique.

La clé Kafka est le nom de la ville.

```text
key = Lille
```

Ce choix permet d'orienter les messages d'une même ville vers la même partition, afin de préserver leur ordre de publication au sein de cette partition.

L'ordre de publication ne garantit pas un ordre chronologique strict des horodatages, notamment lors d'un rejeu historique.

Le consommateur utilise le groupe :

```text
weather-consumer-group
```

## 4. Architecture du pipeline

```mermaid
flowchart TD
    A["Open-Meteo Archive API"] --> B["Batch historique Python"]
    B --> C["Couche brute JSON Lines"]
    C --> D["Validation et chargement batch"]
    D --> E[("PostgreSQL")]
    D --> R[("Table de rejets")]

    F["Open-Meteo Forecast API"] --> G["Producteur Python"]
    C --> S["Mode simulation"]
    S --> K["Kafka : weather.measurements"]
    G --> K

    K --> H["Consommateur Python"]
    H --> E
    H --> I[("Redis")]
    H --> J["Kafka : weather.rejections"]

    E --> L["Streamlit : historique"]
    I --> M["Streamlit : météo actuelle"]
```

Le pipeline comporte deux circuits complémentaires :

- Un circuit historique qui récupère les données par lots, les conserve en JSON Lines et les charge dans PostgreSQL.
- Un circuit streaming qui publie les mesures dans Kafka, les valide et alimente PostgreSQL ainsi que Redis.

Le mode simulation utilise le fichier historique comme source du producteur Kafka.

## 5. Organisation du projet

```text
weather_pipeline/
├── src/
│   ├── config/
│   │   └── settings.py
│   ├── ingestion/
│   │   ├── api_client.py
│   │   ├── historical_loader.py
│   │   └── validation.py
│   ├── streaming/
│   │   ├── producer.py
│   │   └── consumer.py
│   ├── database/
│   │   ├── postgres.py
│   │   ├── redis_client.py
│   │   └── schema.sql
│   └── dashboard/
│       └── app.py
├── data/
│   └── raw/
│       └── weather_history.jsonl
├── tests/
├── .env.example
├── .gitignore
├── .dockerignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

Le répertoire `tests/` contient les tests automatisés et les scripts de vérification des comportements du pipeline.

Le fichier `weather_batch.jsonl` est généré localement lors du traitement historique.

## 6. Traitement par lots

### 6.1. Collecte historique

Le module `historical_loader.py` interroge l'API historique Open-Meteo.

Lors du premier chargement, en l'absence de checkpoint, une période de 30 jours est demandée.

Lors des chargements suivants, la période est calculée à partir du dernier horodatage enregistré dans `weather_batch_state`.

Les données sont récupérées avec une résolution horaire.

### 6.2. Couche brute

Les données sont conservées au format JSON Lines, à raison d'un objet JSON par mesure.

Deux fichiers sont utilisés :

- `weather_batch.jsonl` : données récupérées lors du dernier batch.
- `weather_history.jsonl` : historique cumulé, utilisé notamment pour le rejeu Kafka.

Exemple de mesure :

```json
{
  "city": "Lille",
  "measured_at": "2026-12-12T22:45",
  "temperature_2m": 5.8,
  "relative_humidity_2m": 95.0,
  "precipitation": 0.0,
  "wind_speed_10m": 18.4,
  "pressure_msl": 1015.9
}
```

Les données sources sont demandées en UTC. Les horodatages sans suffixe de fuseau horaire provenant de l'API sont interprétés comme UTC lors du chargement.

Le format JSON Lines facilite la lecture séquentielle, le rejeu et la manipulation des données sans nécessiter de base supplémentaire.

La couche brute conserve les valeurs météorologiques reçues, après transformation structurelle de la réponse API en enregistrements individuels.

### 6.3. Nettoyage et validation

Le module `validation.py` vérifie notamment :

- La présence des champs attendus.
- La validité du nom de la ville.
- La validité de l'horodatage ISO 8601.
- Les types numériques.
- L'absence de valeurs numériques non finies.
- Une humidité comprise entre 0 et 100 %.
- Des précipitations et une vitesse du vent positives ou nulles.
- Une pression atmosphérique strictement positive lorsqu'elle est renseignée.

Les valeurs manquantes sont conservées sous forme de valeurs nulles.

Les mesures invalides sont enregistrées dans la table `weather_rejections` avec leur motif.

### 6.4. Idempotence PostgreSQL

Le chargement repose sur une instruction :

```sql
INSERT INTO weather_measurements (...)
VALUES (...)
ON CONFLICT (city, measured_at)
DO UPDATE SET ...;
```

En cas de conflit, les valeurs existantes non nulles sont conservées. Les valeurs manquantes peuvent être complétées à partir d'une nouvelle mesure.

Ce comportement repose sur l'utilisation de `COALESCE`.

Un rejeu de données identiques ne crée donc pas de nouvelle ligne et ne modifie pas inutilement une mesure déjà complète.

### 6.5. Reprise incrémentale

La progression est conservée dans `weather_batch_state`.

Le checkpoint avance après le traitement du lot et l'identification du dernier horodatage complet d'une séquence horaire continue.

Si des données sont manquantes ou si le traitement échoue, la progression n'est pas avancée au-delà des données considérées comme complètes.

Une relance peut récupérer à nouveau une partie de la période précédente. L'idempotence empêche alors la création de doublons.

### 6.6. Exécution du batch

Avec les services principaux démarrés :

```bash
docker compose --profile batch run --rm --no-deps batch
```

Cette commande interroge l'API historique, charge les nouvelles mesures dans PostgreSQL, actualise les fichiers JSON Lines et met à jour le checkpoint.

Le répertoire `data/raw` est monté dans le conteneur batch afin de conserver les fichiers générés sur la machine hôte.

## 7. Traitement des flux Kafka

### 7.1. Producteur

Le module `producer.py` interroge périodiquement l'API Open-Meteo et transforme les conditions actuelles en messages JSON.

Chaque message est publié dans `weather.measurements` avec le nom de la ville comme clé Kafka.

Le producteur attend la confirmation de publication du broker.

La configuration utilise notamment :

- `acks="all"`.
- Des nouvelles tentatives de publication.
- Un intervalle de collecte configurable.
- Un délai HTTP de 20 secondes par tentative.
- Un maximum de quatre tentatives HTTP.
- Un délai exponentiel entre les nouvelles tentatives.

Les erreurs HTTP 429 et 5xx ainsi que certaines erreurs de connexion et de délai d'attente font l'objet de nouvelles tentatives.

L'en-tête HTTP `Retry-After` est pris en compte lorsqu'il est exploitable.

### 7.2. Consommateur

Le module `consumer.py` lit les messages du topic `weather.measurements`.

Pour chaque message valide, les opérations sont réalisées dans l'ordre suivant :

1. Décodage et validation du message.
2. Insertion ou mise à jour idempotente dans PostgreSQL.
3. Récupération de la mesure de référence enregistrée dans PostgreSQL.
4. Mise à jour idempotente du hash Redis.
5. Confirmation manuelle de l'offset Kafka.

La confirmation automatique des offsets est désactivée :

```python
enable_auto_commit=False
```

L'offset n'est confirmé qu'après la réussite des écritures nécessaires.

### 7.3. Idempotence Redis

Une mesure reçue n'écrase pas systématiquement le hash Redis.

Son horodatage est comparé à celui de la dernière mesure enregistrée :

- Une mesure plus ancienne est ignorée.
- Une mesure identique est ignorée.
- Une mesure plus récente remplace la précédente.
- Une mesure de même horodatage peut compléter ou synchroniser les valeurs à partir de PostgreSQL.

Les opérations Redis utilisent `WATCH`, `MULTI` et `EXEC` afin de protéger la mise à jour contre des modifications concurrentes.

La valeur écrite dans Redis provient de la mesure effectivement stockée dans PostgreSQL.

### 7.4. Gestion des doublons et reprises après panne

Le pipeline adopte une logique de traitement au moins une fois (at-least-once).

Si une erreur survient avant la confirmation de l'offset, Kafka peut redélivrer le message.

Si PostgreSQL a déjà enregistré la mesure, la clé primaire et `ON CONFLICT` empêchent la création d'un doublon.

Si Redis a déjà été mis à jour, la comparaison des horodatages et des valeurs empêche une modification inutile ou le remplacement d'une mesure récente par une ancienne.

En cas d'erreur technique, le consommateur s'arrête sans confirmer le message concerné. Docker peut ensuite redémarrer le service.

Ce mécanisme assure une convergence des données lors du retraitement, sans nécessiter de transaction distribuée entre Kafka, PostgreSQL et Redis.

### 7.5. Gestion des messages invalides

Les messages invalides sont envoyés vers :

```text
weather.rejections
```

Le message de rejet contient le contenu brut reçu et la raison du rejet.

Les cas pris en charge comprennent notamment les erreurs JSON, les encodages invalides, les champs manquants et les valeurs météorologiques incohérentes.

L'offset du message invalide est confirmé après la publication réussie du rejet.

Le consommateur poursuit ensuite le traitement des autres messages.

## 8. Mode simulation

Le mode simulation permet de faire fonctionner le streaming sans interroger Open-Meteo et sans attendre l'intervalle normal de collecte.

Il utilise le fichier :

```text
data/raw/weather_history.jsonl
```

Le fichier fourni contient 864 mesures horaires, correspondant à 36 jours d'historique, du 6 novembre au 11 décembre 2026 inclus, en UTC.

### 8.1. Simulation pour la correction

Pour démarrer uniquement les composants nécessaires au rejeu historique, sans démarrer le producteur connecté à Open-Meteo :

```bash
docker compose stop producer
docker compose up -d postgres redis kafka kafka-init consumer dashboard
docker compose run --rm --no-deps simulation
```

La simulation publie les mesures historiques dans Kafka. Le consommateur les enregistre dans PostgreSQL et actualise Redis.

Le dashboard est disponible sur [http://localhost:8501](http://localhost:8501).

Après téléchargement préalable des images et construction de l'image applicative, ce mode ne nécessite aucun accès à l'API externe. Le réseau interne Docker reste nécessaire à la communication entre les services.

### 8.2. Simulation limitée

Pour rejouer uniquement les 10 premières mesures :

```bash
docker compose run --rm --no-deps simulation python -m src.streaming.producer --simulation --limit 10
```

### 8.3. Retour au mode normal

```bash
docker compose up -d producer
```

Le producteur reprend la collecte périodique Open-Meteo.

## 9. Tableau de bord Streamlit

Le tableau de bord comporte deux vues principales.

### 9.1. Météo actuelle

Source : Redis.

Cette vue affiche :

- La dernière date de mesure disponible.
- La température.
- L'humidité relative.
- La vitesse du vent.
- Les précipitations.
- La pression atmosphérique.

Les valeurs sont récupérées directement depuis le hash Redis de la ville.

### 9.2. Historique météo

Source : PostgreSQL.

Cette vue permet :

- De sélectionner une période.
- De consulter le nombre de mesures.
- De visualiser les températures moyenne, minimale et maximale.
- De choisir une variable météorologique.
- D'afficher son évolution temporelle.
- De consulter les données sous forme de tableau.
- D'exporter les données au format CSV.

Les horodatages sont stockés en UTC et présentés dans le fuseau horaire Europe/Paris.

## 10. Conteneurisation et persistance

Les services sont orchestrés par Docker Compose.

| Service      | Technologie ou fonction            |
| ------------ | ---------------------------------- |
| `postgres`   | PostgreSQL 17                      |
| `kafka`      | Apache Kafka 4.1.1 en mode KRaft   |
| `kafka-init` | Création automatique des topics    |
| `redis`      | Redis 7 Alpine                     |
| `batch`      | Chargement historique à la demande |
| `simulation` | Rejeu initial de l'historique      |
| `producer`   | Collecte continue Open-Meteo       |
| `consumer`   | Validation et stockage             |
| `dashboard`  | Streamlit                          |

Les services Python utilisent une image commune construite à partir de Python 3.13.

Les dépendances entre les services et les contrôles de santé permettent d'attendre la disponibilité des composants nécessaires.

Les volumes persistants sont :

- `postgres_data` : données relationnelles.
- `kafka_data` : messages, métadonnées et offsets Kafka.
- `redis_data` : données Redis.

Les adresses internes Docker sont définies dans `docker-compose.yml`. Les adresses locales sont documentées dans `.env.example`.

| Service    | Port local |
| ---------- | ---------: |
| PostgreSQL |       5432 |
| Kafka      |       9092 |
| Redis      |       6379 |
| Streamlit  |       8501 |

## 11. Tests et validation

### 11.1. Tests automatisés

Les tests unitaires sont réalisés avec pytest.

Pour les exécuter dans Docker :

```bash
docker compose run --rm --no-deps consumer python -m pytest tests -q
```

Pour une exécution dans un environnement Python local disposant des dépendances :

```bash
python -m pytest tests -q
```

Les tests couvrent notamment :

- La validation des mesures.
- Les valeurs manquantes et incohérentes.
- Les erreurs HTTP et nouvelles tentatives.
- La publication Kafka.
- Le mode simulation.
- Le traitement des messages valides et invalides.
- L'ordre des écritures et de confirmation des offsets.
- Les erreurs PostgreSQL, Redis et Kafka.

Résultat obtenu lors de la validation : **87 tests unitaires réussis**.

### 11.2. Tests d'intégration

Des vérifications complémentaires ont été effectuées sur les services réels :

- Chargement historique sans doublons.
- Reprise incrémentale du batch.
- Rejeu Kafka.
- Complétion de mesures partielles dans PostgreSQL.
- Idempotence des mises à jour Redis.
- Publication de messages invalides dans le topic de rejets.
- Reprise du consommateur après des erreurs techniques.
- Conservation des données après recréation des conteneurs.
- Démarrage complet avec des volumes initialement vides.

### 11.3. Résultats obtenus

Résultats observés lors des validations des 12 et 13 décembre 2026 :

| Indicateur                                                         | Résultat |
| ------------------------------------------------------------------ | -------: |
| Tests unitaires réussis                                            |       87 |
| Historique fourni                                                  | 36 jours |
| Mesures dans le fichier historique                                 |      864 |
| Mesures récupérées lors du dernier batch incrémental               |      144 |
| Mesures insérées ou complétées par ce batch                        |      143 |
| Nouveaux rejets lors de ce batch                                   |        0 |
| Mesures PostgreSQL après restauration de l'environnement principal |      893 |
| Mesures PostgreSQL lors du test avec volumes vierges               |      865 |
| Retard Kafka lors du test avec volumes vierges                     |        0 |
| Vues Streamlit fonctionnelles                                      |        2 |

Lors du test de reproductibilité avec des volumes vierges, les 864 mesures historiques ont été chargées par simulation et une mesure supplémentaire a été collectée auprès de l'API.

Les nombres de mesures évoluent naturellement lorsque le producteur fonctionne.

### 11.4. Commandes de vérification

Vérification du nombre de mesures et de la période disponible :

```bash
docker compose exec postgres psql -U weather_user -d weather -c "SELECT city, COUNT(*), MIN(measured_at), MAX(measured_at) FROM weather_measurements GROUP BY city;"
```

Vérification des doublons :

```bash
docker compose exec postgres psql -U weather_user -d weather -c "SELECT city, measured_at, COUNT(*) FROM weather_measurements GROUP BY city, measured_at HAVING COUNT(*) > 1;"
```

Vérification du checkpoint :

```bash
docker compose exec postgres psql -U weather_user -d weather -c "SELECT * FROM weather_batch_state;"
```

Consultation de la dernière mesure Redis :

```bash
docker compose exec redis redis-cli HGETALL weather:Lille:latest
```

Vérification des offsets Kafka :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group weather-consumer-group
```

Consultation des rejets Kafka :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic weather.rejections --from-beginning --timeout-ms 5000
```

Consultation des logs :

```bash
docker compose logs --tail 30 producer consumer
```

## 12. Sécurité et configuration

Les paramètres du projet sont centralisés dans les variables d'environnement.

Le fichier `.env.example` documente les paramètres nécessaires au démarrage.

Le fichier `.env`, les environnements virtuels Python, les caches, les fichiers temporaires et les sauvegardes locales sont exclus du versionnement par `.gitignore`.

La valeur `change_me` est un exemple de mot de passe destiné à un environnement pédagogique local, et non un secret de production.

L'API Open-Meteo ne nécessite aucune clé d'authentification pour l'utilisation non commerciale retenue.

Les services sont configurés pour une utilisation locale. Un déploiement en production nécessiterait notamment une sécurisation des ports, des communications et des accès aux bases de données.

## 13. Limites et améliorations possibles

Le projet répond à un périmètre pédagogique et présente plusieurs limites :

- Une seule localisation est actuellement étudiée.
- La disponibilité et la fraîcheur des données dépendent d'Open-Meteo.
- La fréquence de collecte peut entraîner la réception répétée d'une même mesure.
- Le broker Kafka unique ne fournit pas de haute disponibilité.
- Les écritures PostgreSQL et Redis ne constituent pas une transaction distribuée.
- Un rejet Kafka peut être publié plusieurs fois en cas de panne avant la confirmation de l'offset.
- Le checkpoint batch peut rester bloqué si une donnée historique demeure incomplète.
- Le rejeu Kafka initialise les mesures historiques, mais ne reconstitue pas le checkpoint du batch.
- Les précipitations historiques et actuelles correspondent à des intervalles temporels différents. Elles ne doivent pas être additionnées directement sans harmonisation.
- Les moyennes affichées sont calculées par mesure et non pondérées par la durée des intervalles.
- Les graphiques en courbes peuvent relier des mesures séparées par une période sans collecte.
- La couche brute est conservée sous forme de mesures individuelles, et non sous forme d'une archive intégrale des réponses HTTP originales.

Les améliorations envisageables comprennent la collecte de plusieurs villes, l'automatisation périodique du batch, la surveillance des services, la gestion explicite des intervalles de mesure et le déploiement d'une architecture Kafka répliquée.

## 14. &#x20;Utilisation de l'intelligence artificielle

ChatGPT a été utilisé comme outil d'assistance au développement et à l'apprentissage pour :

- Structurer le projet et définir les étapes de réalisation.
- Comprendre les concepts de Kafka, PostgreSQL, Redis et Docker.
- Proposer et améliorer des portions de code.
- Identifier et corriger des erreurs techniques.
- Concevoir des tests unitaires et des scénarios d'intégration.
- Analyser les résultats des commandes et des tests.
- Préparer et améliorer la documentation technique.

Les commandes, les tests et les vérifications du pipeline ont été exécutés dans l'environnement de développement local.

L'auteur reste responsable du code rendu, de sa validation et de sa compréhension.

## 14. Références

- Open-Meteo : [https://open-meteo.com/](https://open-meteo.com/)
- Documentation Open-Meteo : [https://open-meteo.com/en/docs](https://open-meteo.com/en/docs)
- Conditions d'utilisation Open-Meteo : [https://open-meteo.com/en/terms](https://open-meteo.com/en/terms)
- Apache Kafka : [https://kafka.apache.org/documentation/](https://kafka.apache.org/documentation/)
- PostgreSQL : [https://www.postgresql.org/docs/](https://www.postgresql.org/docs/)
- Redis : [https://redis.io/docs/](https://redis.io/docs/)
- Streamlit : [https://docs.streamlit.io/](https://docs.streamlit.io/)
- Docker Compose : [https://docs.docker.com/compose/](https://docs.docker.com/compose/)
- Pytest : [https://docs.pytest.org/](https://docs.pytest.org/)

Licence : [https://creativecommons.org/licenses/by/4.0/](https://creativecommons.org/licenses/by/4.0/)

Les données ont été restructurées au format JSON Lines, validées et intégrées dans les bases de données du projet.
