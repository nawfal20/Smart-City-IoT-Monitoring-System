# 🏙️ Smart City IoT Monitoring System

Un système de monitoring IoT temps réel simulant des capteurs d'une ville intelligente. Les données transitent par **Apache Kafka**, sont stockées dans **InfluxDB** et visualisées via **Grafana**.

---

## 📐 Architecture

```
[Capteurs IoT simulés]
   TemperatureSensor  ──┐
   CO2Sensor          ──┤──► [Apache Kafka]  ──► [KafkaToInfluxConsumer] ──► [InfluxDB]
                        │        topic: raw-sensors                              │
                        │                                                        ▼
                      KafkaSender                                          [Grafana Dashboard]
```

---

## 🛠️ Stack Technique

| Composant       | Technologie                        | Rôle                                      |
|-----------------|------------------------------------|-------------------------------------------|
| **Producteur**  | Java 17 / Spring Boot 3.2          | Simulation de capteurs IoT                |
| **Broker**      | Apache Kafka 7.5 + Zookeeper       | Transport des messages en temps réel      |
| **Time-series** | InfluxDB 2.7                       | Stockage des données de capteurs          |
| **Visualisation**| Grafana 10.2                      | Dashboards et alertes                     |
| **Cache**       | Redis 7.2                          | État des capteurs                         |
| **Base SQL**    | PostgreSQL 15                      | Données métier persistantes               |
| **Monitoring**  | Kafka UI                           | Interface web de gestion Kafka            |
| **Build**       | Maven                              | Gestion des dépendances Java              |

---

## 📁 Structure du Projet

```
projet_monitoring/
├── docker-compose.yml                          # Infrastructure complète (7 services)
├── pom.xml                                     # Dépendances Maven
├── grafana/
│   └── provisioning/
│       ├── dashboards/
│       │   ├── dashboard-provider.yml          # Config provisioning Grafana
│       │   └── smartcity-dashboard.json        # Dashboard SmartCity
│       └── datasources/
│           └── datasource.yml                  # Connexion InfluxDB ← Grafana
├── init-scripts/
│   └── postgres/                               # Scripts SQL d'initialisation
└── src/main/java/com/iot/
    ├── StartAll.java                           # Point d'entrée global
    ├── sensor/
    │   ├── Sensor.java                         # Interface commune des capteurs
    │   ├── TemperatureSensor.java              # Capteur température (±2°C, toutes les 2s)
    │   ├── CO2Sensor.java                      # Capteur CO2 (±50ppm, toutes les 3s)
    │   ├── KafkaSender.java                    # Producteur Kafka (JSON)
    │   └── SimulatorApp.java                   # Lance tous les capteurs en threads
    └── consumer/
        ├── ConsumerApp.java                    # Lance le consumer
        └── KafkaToInfluxConsumer.java          # Pont Kafka → InfluxDB
```

---

## 🚀 Lancement rapide

### Prérequis

- [Docker](https://www.docker.com/) & Docker Compose
- Java 17+
- Maven 3.8+

### 1. Démarrer l'infrastructure

```bash
docker-compose up -d
```

Ce commande lance 7 services : Zookeeper, Kafka, Kafka UI, Kafka Init (topics), PostgreSQL, InfluxDB, Grafana, Redis.

### 2. Vérifier que tout est prêt

```bash
docker-compose ps
```

Attendre que tous les services soient `healthy`.

### 3. Compiler le projet Java

```bash
mvn clean package -DskipTests
```

### 4. Lancer la simulation

```bash
# Lancer tout d'un coup (simulateur + consumer)
mvn exec:java -Dexec.mainClass="com.iot.StartAll"

# Ou séparément :
mvn exec:java -Dexec.mainClass="com.iot.sensor.SimulatorApp"   # Terminal 1
mvn exec:java -Dexec.mainClass="com.iot.consumer.ConsumerApp"  # Terminal 2
```

---

## 🌐 Interfaces Web

| Service      | URL                                      | Identifiants                          |
|--------------|------------------------------------------|---------------------------------------|
| **Grafana**  | [http://localhost:3000](http://localhost:3000) | `admin` / `smartcity_grafana_pass` |
| **Kafka UI** | [http://localhost:8080](http://localhost:8080) | *(sans authentification)*          |
| **InfluxDB** | [http://localhost:8086](http://localhost:8086) | `admin` / `smartcity_influx_pass`  |

---

## 📡 Capteurs Simulés

### 🌡️ TemperatureSensor (`TEMP-001`)
- **Base :** 22.5 °C
- **Variation :** ±2.0 °C aléatoire
- **Fréquence :** toutes les **2 secondes**
- **Topic Kafka :** `raw-sensors`

### 💨 CO2Sensor (`CO2-001`)
- **Base :** 410.0 ppm
- **Variation :** ±50 ppm aléatoire
- **Fréquence :** toutes les **3 secondes**
- **Topic Kafka :** `raw-sensors`

---

## 📨 Format des messages Kafka

Chaque capteur publie un message JSON sur le topic `raw-sensors` :

```json
{
  "sensorId": "TEMP-001",
  "type": "TEMPERATURE",
  "value": 23.14,
  "timestamp": 1713478800000
}
```

---

## 🗂️ Topics Kafka

| Topic              | Partitions | Rétention  | Usage                          |
|--------------------|------------|------------|--------------------------------|
| `raw-sensors`      | 3          | 7 jours    | Données brutes des capteurs    |
| `processed-events` | 3          | 7 jours    | Événements traités             |
| `alerts`           | 1          | 30 jours   | Alertes système                |

---

## 🗃️ Stockage InfluxDB

- **Organisation :** `smartcity-org`
- **Bucket :** `smartcity`
- **Rétention :** 30 jours
- **Measurement :** `sensor_data`

| Tag           | Exemple       | Description          |
|---------------|---------------|----------------------|
| `sensor_id`   | `TEMP-001`    | Identifiant unique   |
| `sensor_type` | `TEMPERATURE` | Type de capteur      |

| Field   | Type    | Description            |
|---------|---------|------------------------|
| `value` | float   | Valeur mesurée         |

---

## 🔧 Configuration

Les paramètres de connexion sont définis directement dans le code source et dans `docker-compose.yml` :

| Paramètre             | Valeur par défaut              |
|-----------------------|--------------------------------|
| Kafka bootstrap       | `localhost:9092`               |
| InfluxDB URL          | `http://localhost:8086`        |
| InfluxDB Token        | `smartcity-influx-token-dev`   |
| InfluxDB Org          | `smartcity-org`                |
| InfluxDB Bucket       | `smartcity`                    |
| PostgreSQL DB         | `smartcity`                    |
| PostgreSQL User       | `smartcity_user`               |

> ⚠️ Ces valeurs sont destinées au développement local. Ne pas utiliser en production.

---

## 🛑 Arrêt propre

```bash
# Arrêter la simulation Java : Ctrl+C (shutdown hook géré)

# Arrêter l'infrastructure Docker
docker-compose down

# Arrêter et supprimer les volumes (reset complet)
docker-compose down -v
```

---

## 📄 Licence

Ce projet est développé à des fins éducatives et de démonstration.
