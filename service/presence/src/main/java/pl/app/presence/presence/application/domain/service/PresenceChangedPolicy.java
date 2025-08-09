package pl.app.presence.presence.application.domain.service;

import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.stereotype.Component;
import pl.app.common.event.EventPublisher;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.presence.application.domain.model.UserPresence;
import pl.app.presence.presence.application.domain.model.UserPresenceEvent;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
class PresenceChangedPolicy {
    private final ReactiveMongoTemplate mongoTemplate;
    private final EventPublisher eventPublisher;

    public Mono<UserPresence> process(UserPresence domain, Presence newPresence) {
        domain.updateLastSeen();
        if (domain.getPresence().equals(newPresence)) {
            return mongoTemplate.save(domain);
        }
        domain.changePresence(newPresence);
        return mongoTemplate.save(domain)
                .then(eventPublisher.publish(new UserPresenceEvent.UserPresenceChangedEvent(domain.getId(), domain.getUserId(), domain.getPresence(), domain.getLastSeen())))
                .thenReturn(domain);
    }
}
