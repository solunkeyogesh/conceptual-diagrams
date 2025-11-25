import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

@Service
public class ReactiveExampleService {

    private final WebClient webClient;

    public ReactiveExampleService(WebClient.Builder builder) {
        this.webClient = builder.baseUrl("http://localhost:8081").build();
    }

    // --------------------------------------------------------
    // 1) MONO EXAMPLE — Most used Mono operators
    // --------------------------------------------------------
    public Mono<String> fetchUserById(String id) {

        return webClient.get()
                .uri("/users/{id}", id)
                .retrieve()
                .bodyToMono(String.class)

                // === COMMON MONO OPERATORS ===
                .map(body -> "User Data: " + body)                  // transform data
                .filter(data -> data.contains("User"))              // filter condition
                .switchIfEmpty(Mono.just("User Not Found"))         // default fallback
                .timeout(Duration.ofSeconds(2))                     // timeout
                .retry(1)                                           // retry once
                .doOnNext(val -> System.out.println("Received: " + val))
                .doOnError(err -> System.out.println("Error: " + err.getMessage()))
                .onErrorResume(err -> Mono.just("Fallback: Error occurred")); // error fallback
    }




    // --------------------------------------------------------
    // 2) FLUX EXAMPLE — Most used Flux operators
    // --------------------------------------------------------
    public Flux<String> fetchAllOrders(String userId) {

        return webClient.get()
                .uri("/orders?userId={id}", userId)
                .retrieve()
                .bodyToFlux(String.class)

                // === COMMON FLUX OPERATORS ===
                .map(order -> "Order: " + order)                    // transform
                .filter(order -> order.contains("Order"))           // filter items
                .flatMap(order -> Mono.just(order.toUpperCase()))   // async transform
                .take(5)                                            // take first 5 items
                .delayElements(Duration.ofMillis(200))              // simulate streaming
                .doOnNext(o -> System.out.println("Order received: " + o))
                .doOnComplete(() -> System.out.println("Completed"))
                .onErrorContinue((ex, val) ->                        // skip error and continue
                        System.out.println("Error on value " + val))
                .timeout(Duration.ofSeconds(3));                    // timeout entire flux
    }




    // --------------------------------------------------------
    // 3) COMBINATION — zip, concat, merge
    // --------------------------------------------------------
    public Mono<String> combineUserAndOrders(String userId) {

        Mono<String> userMono = fetchUserById(userId);
        Flux<String> orderFlux = fetchAllOrders(userId);

        return Mono.zip(
                userMono,
                orderFlux.collectList(),
                (user, orders) -> "User: " + user + "\nOrders: " + orders
        )
        .doOnNext(val -> System.out.println("Combined Result: " + val))
        .onErrorReturn("Error while combining User + Orders");
    }




    // --------------------------------------------------------
    // 4) MERGE vs CONCAT Usage
    // --------------------------------------------------------
    public Flux<String> mergeExamples() {

        Flux<String> a = Flux.just("A1", "A2").delayElements(Duration.ofMillis(200));
        Flux<String> b = Flux.just("B1", "B2").delayElements(Duration.ofMillis(100));

        return Flux.merge(a, b)   // output interleaved: B1,A1,B2,A2
                .doOnNext(System.out::println);
    }

    public Flux<String> concatExamples() {

        Flux<String> a = Flux.just("A1", "A2");
        Flux<String> b = Flux.just("B1", "B2");

        return Flux.concat(a, b)  // output: A1,A2,B1,B2 (in order)
                .doOnNext(System.out::println);
    }




    // --------------------------------------------------------
    // 5) flatMap vs concatMap
    // --------------------------------------------------------
    public Flux<String> flatMapExample() {

        return Flux.just("X", "Y", "Z")
                .flatMap(letter ->
                        Mono.just(letter + "_processed")
                            .delayElement(Duration.ofMillis(300))
                )
                // flatMap = parallel, unordered
                .doOnNext(System.out::println);
    }

    public Flux<String> concatMapExample() {

        return Flux.just("X", "Y", "Z")
                .concatMap(letter ->
                        Mono.just(letter + "_processed")
                            .delayElement(Duration.ofMillis(300))
                )
                // concatMap = sequential, ordered
                .doOnNext(System.out::println);
    }
}
