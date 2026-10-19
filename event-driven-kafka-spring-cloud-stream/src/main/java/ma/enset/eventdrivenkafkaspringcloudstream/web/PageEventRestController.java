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

    /**
     * Producer REST endpoint:
     * Permet de publier manuellement un événement PageEvent dans un topic Kafka spécifié via HTTP GET.
     * Exemple: GET http://localhost:8080/publish/R2/PageA
     */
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

    /**
     * Real-time Analytics REST Endpoint (Server-Sent Events / SSE):
     * Interroge le State Store local de Kafka Streams ("page-count-store") à l'aide d'InteractiveQueryService
     * et émet chaque seconde les statistiques de fréquentation des pages au format text/event-stream.
     */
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
                        // Durant l'initialisation ou avant les premiers événements, le state store peut ne pas encore être prêt
                        System.err.println("State store not ready yet: " + e.getMessage());
                    }
                    return stringLongMap;
                }).share();
    }
}
