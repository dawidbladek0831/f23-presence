package pl.app.presence.real_time_publisher.application.domain.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import pl.app.presence.real_time_publisher.application.port.in.RealTimePublisher;
import reactor.core.publisher.Mono;

import java.util.Set;
import java.util.UUID;

@Component
@RequiredArgsConstructor
class SseRealTimePublisher implements RealTimePublisher {
    private static final Logger logger = LoggerFactory.getLogger(SseRealTimePublisher.class);
    private final SubscriptionRegistry subscriptionRegistry;
    private final SseEmitterManager emitterManager;
    private final ObjectMapper objectMapper;

    @Override
    public Mono<Void> publish(String domainObjectType, String domainObjectId, Object event) {
        Set<String> subscribers = subscriptionRegistry.getSubscribedUsers(domainObjectType, domainObjectId);

        ServerSentEvent<Object> sse = null;
        try {
            sse = ServerSentEvent.builder()
                    .event(event.getClass().getSimpleName())
                    .id(UUID.randomUUID().toString())
                    .data(objectMapper.writeValueAsString(event))
                    .build();
        } catch (JsonProcessingException e) {
            logger.error("Unable to convert object to JSON: {}", e.getMessage());
        }

        for (String userId : subscribers) {
            emitterManager.sendToUser(userId, sse);
        }

        return Mono.empty();
    }
}