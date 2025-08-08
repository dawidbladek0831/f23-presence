package pl.app.presence.presence.application.domain.service;

import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.stereotype.Component;
import pl.app.common.event.EventPublisher;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.presence.application.domain.model.UserPresence;
import pl.app.presence.presence.application.domain.model.UserPresenceEvent;
import reactor.core.publisher.Mono;

import java.time.Instant;

@Component
@RequiredArgsConstructor
class PresenceCreationPolicy {
    private final ReactiveMongoTemplate mongoTemplate;
    private final EventPublisher eventPublisher;

    public Mono<UserPresence> process(String userId, Presence newPresence) {
        var domain = new UserPresence(userId, newPresence, Instant.now());
        if (Presence.OFFLINE.equals(domain.getPresence())) {
            return mongoTemplate.save(domain)
                    .thenReturn(domain);
        }
        return mongoTemplate.save(domain)
                .then(eventPublisher.publish(new UserPresenceEvent.UserPresenceChangedEvent(domain.getId(), domain.getUserId(), domain.getPresence(), domain.getLastSeen())))
                .thenReturn(domain);
    }
}
