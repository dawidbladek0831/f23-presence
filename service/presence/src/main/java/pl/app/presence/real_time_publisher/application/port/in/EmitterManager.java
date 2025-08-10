package pl.app.presence.real_time_publisher.application.port.in;

import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;

public interface EmitterManager {
    Flux<ServerSentEvent<Object>> getFluxForUser(String userId);

    void sendToUser(String userId, ServerSentEvent<Object> event);

    void removeUser(String userId);
}