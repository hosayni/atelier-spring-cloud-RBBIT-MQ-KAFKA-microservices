# Atelier Microservices — Spring Boot, Spring Cloud, RabbitMQ, Apache Kafka & Resilience4J

Projet complet illustrant une architecture microservices Java/Spring Cloud avec configuration centralisée, découverte de services, passerelle API, communication synchrone tolérante aux pannes (**OpenFeign**, **WebClient**, **Resilience4J**) et messagerie asynchrone événementielle (**RabbitMQ** avec Dead Letter Queue et **Apache Kafka** en mode KRaft).

---

## Table des matières

1. [Objectifs pédagogiques & Stack technique](#1-objectifs-pédagogiques--stack-technique)
2. [Architecture globale](#2-architecture-globale)
3. [Inventaire des services & ports](#3-inventaire-des-services--ports)
4. [Arborescence du projet](#4-arborescence-du-projet)
5. [Prérequis](#5-prérequis)
6. [Démarrage pas à pas](#6-démarrage-pas-à-pas)
7. [Scénarios de test & validation](#7-scénarios-de-test--validation)
8. [Captures d'écran de l'atelier](#8-captures-décran-de-latelier)
9. [Dépannage rapide](#9-dépannage-rapide)

---

## 1. Objectifs pédagogiques & Stack technique

| Composant | Technologie / Version | Rôle dans l'atelier |
| :--- | :--- | :--- |
| **Langage & Build** | Java 17 (Temurin) / Maven 3.9+ | Compilation et exécution des 6 microservices |
| **Framework** | Spring Boot `3.4.12` | Socle applicatif de chaque microservice |
| **Écosystème Cloud** | Spring Cloud `2024.0.3` | Config Server, Netflix Eureka, API Gateway, OpenFeign |
| **Résilience** | Resilience4J (`CircuitBreaker` + `Retry`) | Tolérance aux pannes et méthode de repli (`fallbackProduct`) |
| **Broker AMQP** | RabbitMQ `3-management` (Docker) | Messagerie asynchrone avec Exchange Direct, Retries & **DLQ** |
| **Streaming distribué** | Apache Kafka `3.9.1` KRaft (Docker) | Publication/consommation sur le topic `orders-events` (3 partitions) |

---

## 2. Architecture globale

```mermaid
flowchart LR
    Client["Client HTTP / REST"] -->|"HTTP :8080"| GW["api-gateway (:8080)"]
    GW -->|"/products/** (lb://PRODUCT-SERVICE)"| PS["product-service (:8081)"]
    GW -->|"/orders/** (lb://ORDER-SERVICE)"| OS["order-service (:8082)"]

    OS -->|"OpenFeign / WebClient + Resilience4J"| PS
    OS -->|"RabbitTemplate -> orders.exchange (order.created)"| RMQ["RabbitMQ (:5672 / :15672)"]
    OS -->|"KafkaTemplate -> orders-events (3 partitions)"| KFK["Apache Kafka KRaft (:9092)"]

    RMQ -->|"Queue: orders.notifications"| NS["notification-service (:8083)"]
    RMQ -.->|"Après 3 échecs -> orders.dlx / order.created.dlq"| DLQ["orders.notifications.dlq"]
    KFK -->|"Group: atelier-notifications"| NS

    CS["config-server (:8888)"] -.->|"config-repo/product-service.yml"| PS
    CS -.->|"optional:configserver"| OS
    EUR["discovery-server / Eureka (:8761)"] <-->|"Enregistrement & découverte"| GW
    EUR <--> PS
    EUR <--> OS
    EUR <--> NS
```

### Flux métier lors d'une création de commande (`POST /orders`)
1. Le client appelle `order-service` (port `8082`, ou via `api-gateway` sur `8080`) avec `{"productId": 1, "quantity": 2}`.
2. `ProductResilienceService` interroge `PRODUCT-SERVICE` via **OpenFeign** (`mode=feign`, par défaut) ou **WebClient** (`mode=webclient`), protégé par `@CircuitBreaker(name = "productService", fallbackMethod = "fallbackProduct")` et `@Retry(name = "productService")`.
3. **Cas nominal** (`productId = 1`) :
   - `product-service` retourne `{"id": 1, "name": "Clavier", "price": 249.90}`.
   - `order-service` calcule `total = 499.80`, répond **201 Created** avec `status = "CREATED"`, puis publie `OrderCreatedEvent` vers **RabbitMQ** (`orders.exchange`) et **Apache Kafka** (`orders-events`).
   - `notification-service` consomme l'événement depuis les deux brokers (`OrderNotificationListener` et `KafkaOrderListener`).
4. **Cas dégradé** (`product-service` arrêté ou `404` sur `id != 1`) :
   - Resilience4J déclenche `fallbackProduct`, retourne `Produit indisponible (Fallback)` avec `price = 0` et `status = "FALLBACK_PRODUCT_UNAVAILABLE"`, sans publier vers les brokers.
5. **Cas Dead Letter Queue (DLQ)** :
   - Si `OrderNotificationListener` reçoit un événement avec `quantity <= 0` ou `productId == 999`, il lève `IllegalArgumentException`. Après 3 tentatives (`max-attempts: 3`, `initial-interval: 1000ms`) et `default-requeue-rejected: false`, RabbitMQ route le message vers l'exchange `orders.dlx` et la file `orders.notifications.dlq`.

---

## 3. Inventaire des services & ports

| Service | Port | Profil / Identifiants | Rôle |
| :--- | :--- | :--- | :--- |
| **RabbitMQ** (`docker-compose.yml`) | `5672` (AMQP), `15672` (UI) | User: `atelier` / Pass: `atelier123` | Broker AMQP + interface de gestion et DLQ |
| **Apache Kafka** (`docker-compose.yml`) | `9092` (PLAINTEXT) | Mode KRaft (`KAFKA_NODE_ID: 1`) | Bus d'événements distribué (`orders-events`) |
| `config-server` | `8888` | Profil `native` (`./config-repo`) | Serveur de configuration centralisée |
| `discovery-server` | `8761` | Eureka Server | Registre et tableau de bord des microservices |
| `product-service` | `8081` | App Eureka: `PRODUCT-SERVICE` | Catalogue produits (`/products/{id}`, `/products/config-test`) |
| `order-service` | `8082` | App Eureka: `ORDER-SERVICE` | Prise de commandes (`/orders`), Feign/WebClient, Resilience4J, producteurs |
| `api-gateway` | `8080` | App Eureka: `API-GATEWAY` | Point d'entrée unique (`/products/**`, `/orders/**` via `lb://`) |
| `notification-service` | `8083` | App Eureka: `NOTIFICATION-SERVICE` | Consommateur RabbitMQ (avec DLQ) et Kafka (`atelier-notifications`) |

---

## 4. Arborescence du projet

```text
springcloud-atelier/
├── docker-compose.yml                  # RabbitMQ 3-management + Apache Kafka 3.9.1 (KRaft)
├── config-repo/
│   └── product-service.yml             # Configuration externalisée pour product-service
├── config-server/                      # Port 8888 — Spring Cloud Config Server (profil native)
├── discovery-server/                   # Port 8761 — Netflix Eureka Server
├── product-service/                    # Port 8081 — API Produits
├── order-service/                      # Port 8082 — API Commandes, Resilience4J, RabbitMQ & Kafka Producers
├── api-gateway/                        # Port 8080 — Spring Cloud Gateway (routage lb://)
├── notification-service/               # Port 8083 — Consommateurs RabbitMQ (DLQ) & Kafka
└── screenshots/                        # 13 captures d'écran de vérification (fig01 à fig13)
```

---

## 5. Prérequis

- **Java** 17 ou 21 (`java -version`)
- **Apache Maven** 3.8+ (`mvn -version`)
- **Docker** & **Docker Compose** (`docker compose version`)

---

## 6. Démarrage pas à pas

### Étape 1 — Lancer l'infrastructure Docker (RabbitMQ + Kafka)

```bash
docker compose up -d
docker compose ps
```

Créer le topic Kafka `orders-events` avec 3 partitions et un facteur de réplication de 1 :

```bash
docker exec -it $(docker compose ps -q kafka) /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic orders-events --partitions 3 --replication-factor 1
```

### Étape 2 — Démarrer les 6 microservices dans l'ordre exact

Ouvrir un terminal par service (ou lancer en arrière-plan avec redirection vers `/tmp/*.log`) :

```bash
# 1. Config Server (8888)
cd config-server && mvn spring-boot:run

# 2. Discovery Server / Eureka (8761)
cd discovery-server && mvn spring-boot:run

# 3. Product Service (8081)
cd product-service && mvn spring-boot:run

# 4. Order Service (8082)
cd order-service && mvn spring-boot:run

# 5. API Gateway (8080)
cd api-gateway && mvn spring-boot:run

# 6. Notification Service (8083)
cd notification-service && mvn spring-boot:run
```

> Vérifier que les 4 clients (`API-GATEWAY`, `NOTIFICATION-SERVICE`, `ORDER-SERVICE`, `PRODUCT-SERVICE`) apparaissent avec le statut **UP** sur `http://localhost:8761`.

---

## 7. Scénarios de test & validation

### A. Configuration centralisée & Service Produit
```bash
# Configuration servie par Config Server
curl http://localhost:8888/product-service/default

# Message chargé dans product-service
curl http://localhost:8081/products/config-test

# Produit 1 en direct (200 OK -> Clavier, 249.90)
curl -i http://localhost:8081/products/1
```

### B. Création de commande directe & via API Gateway
```bash
# Commande directe sur order-service (201 Created -> status: CREATED, total: 499.80)
curl -i -X POST http://localhost:8082/orders \
  -H "Content-Type: application/json" \
  -d '{"productId":1,"quantity":2}'

# Lecture produit via API Gateway
curl -i http://localhost:8080/products/1

# Commande via API Gateway (OpenFeign par défaut)
curl -i -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"productId":1,"quantity":2}'

# Commande via API Gateway avec WebClient
curl -i -X POST "http://localhost:8080/orders?mode=webclient" \
  -H "Content-Type: application/json" \
  -d '{"productId":1,"quantity":2}'
```

### C. Inspection Kafka (partitions, offsets et logs)
```bash
# Décrire le topic orders-events (3 partitions)
docker exec -it $(docker compose ps -q kafka) /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic orders-events

# Vérifier les offsets du groupe de consommateurs
docker exec -it $(docker compose ps -q kafka) /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group atelier-notifications
```

### D. Test Dead Letter Queue (RabbitMQ DLQ)
Dans `OrderNotificationListener`, tout message reçu sur `orders.notifications` avec `productId == 999` ou `quantity <= 0` déclenche une exception et est routé vers `orders.notifications.dlq` après 3 tentatives :
- Interfaces web : `http://localhost:15672/#/queues` (`atelier` / `atelier123`).
- Lors d'une publication sur `orders.exchange` (`routing_key: order.created`) avec `{"orderId":"dlq-test-999","productId":999,"quantity":1,"status":"CREATED"}`, le message passe dans `orders.notifications.dlq` après épuisement des retries.

### E. Tolérance aux pannes Resilience4J (Fallback)
1. Arrêter `product-service` (port `8081`).
2. Envoyer une commande via l'API Gateway :
   ```bash
   curl -i -X POST http://localhost:8080/orders \
     -H "Content-Type: application/json" \
     -d '{"productId":1,"quantity":2}'
   ```
3. La réponse retourne `"status": "FALLBACK_PRODUCT_UNAVAILABLE"`, `"name": "Produit indisponible (Fallback)"`, `"total": 0`, et `order-service` trace `[FALLBACK Resilience4J] PRODUCT-SERVICE indisponible...`.
4. Redémarrer `product-service` pour rétablir le fonctionnement nominal.

---

## 8. Captures d'écran de l'atelier

| Figure | Description | Aperçu |
| :--- | :--- | :--- |
| **Fig. 01** | Vérification des prérequis (`java`, `mvn`, `docker compose`) | ![Prérequis](screenshots/fig01_prerequis.png) |
| **Fig. 02** | Démarrage des conteneurs Docker (`rabbitmq` & `kafka`) | ![Docker PS](screenshots/fig02_docker_ps.png) |
| **Fig. 03** | Interface d'administration RabbitMQ (`localhost:15672`) | ![RabbitMQ UI](screenshots/fig03_rabbitmq_ui.png) |
| **Fig. 04** | Création de commande (`POST :8082/orders`, **201**) & logs RabbitMQ | ![Commande et logs RabbitMQ](screenshots/fig04_order_rest_logs.png) |
| **Fig. 05** | Files RabbitMQ et routage vers `orders.notifications.dlq` | ![RabbitMQ DLQ](screenshots/fig05_rabbitmq_queues_dlq.png) |
| **Fig. 06** | Description du topic Kafka `orders-events` & offsets du groupe | ![Kafka Topic Offsets](screenshots/fig06_kafka_topic_offsets.png) |
| **Fig. 07** | Tableau de bord Eureka (`localhost:8761`, 4 services `UP`) | ![Eureka Dashboard](screenshots/fig07_eureka_dashboard.png) |
| **Fig. 08** | Configuration centralisée (`localhost:8888/product-service/default`) | ![Config Server](screenshots/fig08_config_server.png) |
| **Fig. 09** | Appel direct `product-service` (`GET :8081/products/1`) | ![Product Direct](screenshots/fig09_product_direct.png) |
| **Fig. 10** | Appel direct `order-service` (`POST :8082/orders`, **201 Created**) | ![Order Direct](screenshots/fig10_order_direct.png) |
| **Fig. 11** | Appels routés via `api-gateway` (`:8080/products/1` & `:8080/orders`) | ![API Gateway](screenshots/fig11_api_gateway.png) |
| **Fig. 12** | Simulation de panne `product-service` & fallback Resilience4J | ![Resilience4J Panne](screenshots/fig12_resilience4j_panne.png) |
| **Fig. 13** | Logs producteur & consommateur Kafka (`order-service` & `notification-service`) | ![Kafka Logs](screenshots/fig13_kafka_logs.png) |

---

## 9. Dépannage rapide

- **Port déjà utilisé** (`8080`, `8081`, `8082`, `8083`, `8761`, `8888`) : libérer le port concerné avec `fuser -k <PORT>/tcp`.
- **La passerelle répond `503 Service Unavailable` juste après démarrage** : attendre quelques secondes que le cache de registres Eureka se rafraîchisse dans `api-gateway`.
- **RabbitMQ / Kafka injoignables au démarrage** : vérifier l'état des conteneurs via `docker compose ps` avant de démarrer `order-service` et `notification-service`.
