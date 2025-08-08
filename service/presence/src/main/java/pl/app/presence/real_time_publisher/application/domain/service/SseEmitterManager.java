package pl.app.presence.real_time_publisher.application.domain.service;

import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import pl.app.presence.real_time_publisher.application.port.in.EmitterManager;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
class SseEmitterManager implements EmitterManager {
    private final Map<String, Sinks.Many<ServerSentEvent<Object>>> userEmitters = new ConcurrentHashMap<>();

    public Flux<ServerSentEvent<Object>> getFluxForUser(String userId) {
        return userEmitters
                .computeIfAbsent(userId, id -> Sinks.many().multicast().onBackpressureBuffer())
                .asFlux();
    }

    public void sendToUser(String userId, ServerSentEvent<Object> event) {
        Sinks.Many<ServerSentEvent<Object>> sink = userEmitters.get(userId);
        if (sink != null) {
            sink.tryEmitNext(event);
        }
    }

    public void removeUser(String userId) {
        Sinks.Many<ServerSentEvent<Object>> sink = userEmitters.remove(userId);
        if (sink != null) {
            sink.tryEmitComplete();
        }
    }
}