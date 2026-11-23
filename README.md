# Compte-Rendu de Travaux Pratiques : Architectures Pilotées par les Événements avec Apache Kafka et Spring Cloud Stream

**Établissement :** École Normale Supérieure de l'Enseignement Technique (ENSET)  
**Module :** Systèmes Distribués et DevOps  
**Réalisé par :** ABOULFALAH Khadija  
**Responsable du Module :** Professeur Mohamed Youssfi  

---

## 1. Introduction et Contexte

Les architectures traditionnelles orientées requêtes (Request-Driven Architecture), reposant sur des échanges synchrones de type HTTP/REST ou RPC, introduisent un couplage temporel et spatial fort entre les services. Lorsque la charge augmente ou qu'un service consommateur devient indisponible, ces architectures présentent des risques de blocage en cascade et des difficultés de passage à l'échelle.

L'approche pilotée par les événements (Event-Driven Architecture - EDA) permet de découpler entièrement les producteurs d'informations de leurs consommateurs :
- **Découplage temporel :** Le producteur publie un événement sans attendre qu'un consommateur soit immédiatement en ligne ou disponible pour le traiter.
- **Découplage spatial :** Le producteur n'a aucune connaissance de l'adresse réseau ou de l'identité des consommateurs.
- **Scalabilité et tolérance aux pannes :** La persistance des messages dans un journal distribué (Distributed Commit Log) permet d'absorber les pics de charge et de rejouer les flux en cas d'incident.

L'objectif de cette activité pratique est de concevoir et de déployer une infrastructure complète de traitement de données en flux continu en combinant Apache Kafka, Spring Cloud Stream et Kafka Streams, puis de restituer les indicateurs calculés en temps réel sur une interface web réactive via Server-Sent Events (SSE).

---

## 2. Architecture Globale de la Solution

Le système implémenté comprend plusieurs composants communicant de manière asynchrone à travers des topics Kafka :

1. **Broker Kafka et Zookeeper :** Infrastructure de messagerie distribuée orchestrée via Docker Compose.
2. **Producteur REST (Service Web) :** Expose une interface HTTP permettant de publier des événements unitaires `PageEvent` vers un topic arbitraire en utilisant `StreamBridge`.
3. **Consommateur de Messages :** Bean Spring de type `Consumer<PageEvent>` à l'écoute d'un topic Kafka (`R2`) pour traiter et journaliser les événements.
4. **Générateur Périodique (Supplier) :** Bean Spring de type `Supplier<PageEvent>` générant automatiquement des événements de navigation (`P1`, `P2`) à cadence régulière vers le topic `R1`.
5. **Moteur d'Analyse Temps Réel (Kafka Streams) :** Fonction de streaming `Function<KStream<String, PageEvent>, KStream<String, Long>>` effectuant un fenêtrage temporel glissant de 5 secondes, comptant les visites par page et matérialisant l'état dans un magasin local (State Store RocksDB nommé `page-count-store`).
6. **Contrôleur Réactif et Interface Web :** Endpoint REST produisant un flux Server-Sent Events (`text/event-stream`) qui interroge interactivement le State Store et alimente un tableau de bord dynamique utilisant la bibliothèque JavaScript Smoothie Charts.

```text
[Navigateur / Client HTTP]
         │
         │  GET /publish/{topic}/{name}
         ▼
[PageEventRestController] ──(StreamBridge)──> [Topic Kafka R2] ──> [pageEventConsumer]
                                                                        (Affichage Logs)
[pageEventSupplier] ──(Émission 200ms)──────> [Topic Kafka R1]
                                                    │
                                                    ▼
                                          [kStreamFunction]
                                          (Kafka Streams API)
                                            - GroupBy Page
                                            - Windowing (5s)
                                            - Count
                                                    │
                                                    ▼
                                          [State Store RocksDB]
                                           "page-count-store"
                                                    │
                                                    ▼
[PageEventRestController] <────────────── [InteractiveQueryService]
  GET /analytics (SSE)
         │
         ▼  (text/event-stream)
[Dashboard Web: index.html]
 (Smoothie Charts - Courbes P1 & P2)
```

---

## 3. Déploiement de l'Infrastructure avec Docker

Afin d'assurer un environnement de déploiement reproductible et isolé, Apache Kafka et Apache Zookeeper sont exécutés dans des conteneurs gérés par Docker Compose.

### 3.1. Spécification du fichier `docker-compose.yml`

```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper
    restart: always
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
      KAFKA_JVM_PERFORMANCE_OPTS: "-XX:-UseContainerSupport"
      EXTRA_ARGS: "-XX:-UseContainerSupport"
    ports:
      - "2181:2181"

  kafka-broker:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka-broker
    restart: always
    ports:
      - "9092:9092"
    depends_on:
      - zookeeper
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://kafka-broker:29092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_JVM_PERFORMANCE_OPTS: "-XX:-UseContainerSupport"
```

*Note technique sur la configuration :* L'argument JVM `-XX:-UseContainerSupport` a été explicitement configuré pour éviter les incompatibilités d'analyse des métriques `cgroup v2` rencontrées avec les versions récentes de Docker Desktop sous Windows/WSL2.

### 3.2. Commandes de Démarrage et Validation

```bash
# Démarrer les services en arrière-plan
docker-compose up -d

# Vérifier l'état d'exécution des conteneurs
docker ps
```

Les conteneurs `zookeeper` et `kafka-broker` affichent le statut `Up` et écoutent respectivement sur les ports `2181` et `9092`.

---

## 4. Implémentation de l'Application Spring Boot

### 4.1. Configuration des Dépendances (`pom.xml`)

L'application repose sur Spring Boot 3 et Spring Cloud 2023. Les dépendances majeures incluent :
- `spring-boot-starter-web` et `spring-boot-starter-webflux` : Exposition des points d'accès REST et support de la programmation réactive non-bloquante (`Flux`, Server-Sent Events).
- `spring-cloud-stream` : Couche d'abstraction facilitant l'intégration des systèmes de messagerie via des interfaces fonctionnelles.
- `spring-cloud-stream-binder-kafka` : Binder officiel assurant la liaison entre Spring Cloud Stream et le broker Kafka.
- `spring-cloud-stream-binder-kafka-streams` et `kafka-streams` : Moteur de calcul haute performance pour les opérations avec état (Stateful Stream Processing).

### 4.2. Entité Métier : `PageEvent.java`

Classe représentant l'événement de visite d'une page web :

```java
package ma.enset.eventdrivenkafkaspringcloudstream.entities;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

import java.util.Date;

@Data
@NoArgsConstructor
@AllArgsConstructor
@ToString
@Builder
public class PageEvent {
    private String name;     // Identifiant de la page (ex: P1, P2)
    private String user;     // Identifiant de l'utilisateur
    private Date date;       // Horodatage de l'événement
    private long duration;   // Temps passé sur la page en millisecondes
}
```

### 4.3. Services de Streaming : `PageEventService.java`

Ce composant regroupe les fonctions métier exploitées par Spring Cloud Stream :

```java
package ma.enset.eventdrivenkafkaspringcloudstream.services;

import ma.enset.eventdrivenkafkaspringcloudstream.entities.PageEvent;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Date;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

@Service
public class PageEventService {

    // 1. Consommateur de messages depuis le topic R2
    @Bean
    public Consumer<PageEvent> pageEventConsumer() {
        return (input) -> {
            System.out.println("***********************************");
            System.out.println("Received PageEvent: " + input.toString());
            System.out.println("***********************************");
        };
    }

    // 2. Producteur périodique alimentant le topic R1
    @Bean
    public Supplier<PageEvent> pageEventSupplier() {
        return () -> new PageEvent(
                Math.random() > 0.5 ? "P1" : "P2",
                Math.random() > 0.5 ? "U1" : "U2",
                new Date(),
                10 + new Random().nextInt(9000)
        );
    }

    // 3. Traitement en flux Kafka Streams avec fenêtrage temporel
    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction() {
        return (input) -> input
                .filter((k, v) -> v.getDuration() > 100)
                .map((k, v) -> new KeyValue<>(v.getName(), 0L))
                .groupBy((k, v) -> k, Grouped.with(Serdes.String(), Serdes.Long()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMillis(5000)))
                .count(Materialized.as("page-count-store"))
                .toStream()
                .map((k, v) -> new KeyValue<>(k.key(), v));
    }
}
```

### 4.4. Contrôleur REST et Streaming Réactif : `PageEventRestController.java`

Le contrôleur remplit deux fonctions distinctes :
1. Publier dynamiquement des événements unitaires à la demande à l'aide de l'utilitaire `StreamBridge`.
2. Interroger périodiquement le magasin d'état local (`ReadOnlyWindowStore`) géré par Kafka Streams et exposer les résultats sous la forme d'un flux Server-Sent Events (`MediaType.TEXT_EVENT_STREAM_VALUE`).

```java
package ma.enset.eventdrivenkafkaspringcloudstream.web;

import ma.enset.eventdrivenkafkaspringcloudstream.entities.PageEvent;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

@RestController
public class PageEventRestController {

    private final StreamBridge streamBridge;
    private final InteractiveQueryService interactiveQueryService;

    public PageEventRestController(StreamBridge streamBridge, InteractiveQueryService interactiveQueryService) {
        this.streamBridge = streamBridge;
        this.interactiveQueryService = interactiveQueryService;
    }

    @GetMapping("/publish/{topic}/{name}")
    public PageEvent publish(@PathVariable String topic, @PathVariable String name) {
        PageEvent pageEvent = new PageEvent(
                name,
                Math.random() > 0.5 ? "User1" : "User2",
                new Date(),
                new Random().nextInt(9000)
        );
        streamBridge.send(topic, pageEvent);
        return pageEvent;
    }

    @GetMapping(path = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Map<String, Long>> analytics() {
        return Flux.interval(Duration.ofSeconds(1))
                .map(sequence -> {
                    Map<String, Long> stringLongMap = new HashMap<>();
                    try {
                        ReadOnlyWindowStore<String, Long> windowStore = interactiveQueryService.getQueryableStore(
                                "page-count-store",
                                QueryableStoreTypes.windowStore()
                        );
                        Instant now = Instant.now();
                        Instant from = now.minusMillis(5000);
                        KeyValueIterator<Windowed<String>, Long> fetchAll = windowStore.fetchAll(from, now);

                        while (fetchAll.hasNext()) {
                            KeyValue<Windowed<String>, Long> next = fetchAll.next();
                            stringLongMap.put(next.key.key(), next.value);
                        }
                    } catch (Exception e) {
                        System.err.println("Magasin d'état temporairement indisponible : " + e.getMessage());
                    }
                    return stringLongMap;
                }).share();
    }
}
```

### 4.5. Configuration Applicative (`application.properties`)

```properties
server.port=8080
spring.application.name=event-driven-kafka-spring-cloud-stream

# Adresse du broker Kafka
spring.cloud.stream.kafka.binder.brokers=localhost:9092

# Définition des fonctions Spring Cloud Stream actives
spring.cloud.function.definition=pageEventConsumer;pageEventSupplier;kStreamFunction
spring.cloud.stream.function.definition=pageEventConsumer;pageEventSupplier;kStreamFunction

# Intervalle d'émission du Supplier (200 millisecondes)
spring.cloud.stream.poller.fixed-delay=200

# Mappage des liaisons (Bindings)
spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=R2
spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=R1
spring.cloud.stream.bindings.kStreamFunction-in-0.destination=R1
spring.cloud.stream.bindings.kStreamFunction-out-0.destination=R3

# Configuration Kafka Streams
spring.cloud.stream.kafka.streams.binder.applicationId=page-event-analytics-app
spring.cloud.stream.kafka.streams.binder.configuration.commit.interval.ms=1000
spring.cloud.stream.kafka.streams.binder.configuration.default.key.serde=org.apache.kafka.common.serialization.Serdes$StringSerde
spring.cloud.stream.kafka.streams.binder.configuration.default.value.serde=org.apache.kafka.common.serialization.Serdes$StringSerde
```

### 4.6. Interface Utilisateur Temps Réel (`src/main/resources/static/index.html`)

L'application web client consomme le point de terminaison `/analytics` via l'API standard JavaScript `EventSource` et met à jour en continu les séries temporelles dessinées sur un élément `<canvas>` :

```html
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <title>Analytics</title>
    <script src="https://cdnjs.cloudflare.com/ajax/libs/smoothie/1.34.0/smoothie.min.js"></script>
    <style>
        body {
            margin: 20px;
            background-color: #ffffff;
            font-family: Arial, sans-serif;
        }
        #chart2 {
            background-color: #000000;
        }
    </style>
</head>
<body>
    <canvas id="chart2" width="600" height="400"></canvas>
    <script>
        var index = -1;
        randomColor = function () {
            ++index;
            if (index >= colors.length) index = 0;
            return colors[index];
        }

        var pages = ["P1", "P2"];
        var colors = [
            {sroke: 'rgba(0, 255, 0, 1)', fill: 'rgba(0, 255, 0, 0.2)'},
            {sroke: 'rgba(255, 0, 0, 1)', fill: 'rgba(255, 0, 0, 0.2)'}
        ];

        var courbe = [];
        var smoothieChart = new SmoothieChart({tooltip: true});
        smoothieChart.streamTo(document.getElementById("chart2"), 500);

        pages.forEach(function (v) {
            courbe[v] = new TimeSeries();
            col = randomColor();
            smoothieChart.addTimeSeries(courbe[v], {strokeStyle: col.sroke, fillStyle: col.fill, lineWidth: 2});
        });

        var stockEventSource = new EventSource("/analytics");
        stockEventSource.addEventListener("message", function (event) {
            var data = JSON.parse(event.data);
            pages.forEach(function (v) {
                var val = data[v] !== undefined ? data[v] : 0;
                courbe[v].append(new Date().getTime(), val);
            });
        });
    </script>
</body>
</html>
```

---

## 5. Résultats Expérimentaux et Validation

### 5.1. Démarrage de l'Application

Après démarrage de l'infrastructure Kafka (`docker-compose up -d`), l'application Spring Boot est exécutée avec la commande :
```bash
mvn spring-boot:run
```

L'application établit sa connexion avec le cluster Kafka sur le port `9092`, initialise la topologie Kafka Streams et démarre le serveur web embarqué Tomcat sur le port `8080`.

### 5.2. Visualisation en Temps Réel du Flux de Données

En accédant à l'URL `http://localhost:8080/index.html` via le navigateur Google Chrome, le graphique en temps réel restitue dynamiquement l'évolution de la fréquentation des pages `P1` et `P2`.

![Visualisation du Stream Analytics en temps reel avec Smoothie Charts](screenshots/analytics.png)

### 5.3. Analyse des Résultats Observés

1. **Rendu Graphique (Canvas Smoothie Charts) :**
   - La courbe verte correspond à la page `P1` et la courbe rouge correspond à la page `P2`.
   - L'infobulle interactive positionnée sur le marqueur temporel (21:51:19) indique les valeurs cumulées sur la fenêtre active : `P1 = 13.00` et `P2 = 8.00`, avec une valeur maximale de pointe enregistrée à `14.00`.
   - Le tracé fluide met en évidence l'évaluation continue de la fenêtre temporelle de 5 secondes (*Tumbling Window*).

2. **Flux Réactif Server-Sent Events (Inspecteur Réseau DevTools) :**
   - La requête HTTP vers la ressource `/analytics` est maintenue ouverte de manière persistante (`EventStream`).
   - Le serveur Spring Boot pousse chaque seconde un objet JSON sérialisé représentant l'état du magasin RocksDB à cet instant précis :
     ```text
     data: {"P1":6,"P2":2}
     data: {"P1":10,"P2":3}
     data: {"P1":11,"P2":7}
     data: {"P1":13,"P2":10}
     data: {"P1":2,"P2":1}
     data: {"P1":6,"P2":2}
     data: {"P1":7,"P2":7}
     ```
   - La variabilité des valeurs confirme la génération stochastique par le `Supplier` et l'exactitude du calcul d'agrégation effectué par Kafka Streams.

---

## 6. Conclusion

Ce projet a permis de concrétiser l'ensemble des étapes de mise en œuvre d'une architecture orientée événements :
1. **Conteneurisation et infrastructure :** Déploiement automatisé d'un cluster Kafka fonctionnel via Docker Compose.
2. **Modèle Fonctionnel Spring Cloud Stream :** Mise en œuvre des abstractions Java (`Supplier`, `Consumer`, `Function`) découplant le code métier du middleware de transport sous-jacent.
3. **Traitement d'état en flux continu :** Exploitation de Kafka Streams pour effectuer des calculs de fenêtrage temporel et matérialiser les agrégats dans un State Store local performant.
4. **Intégration Réactive :** Exposition des résultats sous forme de Server-Sent Events permettant un affichage graphique fluide sans nécessiter de mécanisme de polling traditionnel côté client.
