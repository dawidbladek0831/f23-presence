package pl.app.presence.presence.application.domain.service;

import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.stereotype.Component;
import pl.app.common.event.EventPublisher;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.presence.application.domain.model.UserPresence;
import pl.app.presence.presence.application.domain.model.UserPresenceEvent;
import reactor.core.publisher.Mono;

import java.util.function.Function;

@Component
@RequiredArgsConstructor
class PresenceChangedPolicy {
    private static final Logger logger = LoggerFactory.getLogger(PresenceChangedPolicy.class);
    private final ReactiveMongoTemplate mongoTemplate;
    private final EventPublisher eventPublisher;

    public Mono<UserPresence> process(UserPresence domain, Presence newPresence) {
        domain.updateLastSeen();
        if (domain.getPresence().equals(newPresence)) {
            return mongoTemplate.save(domain);
        }
        return Mono.fromCallable(() -> {
                    domain.changePresence(newPresence);
                    return mongoTemplate.save(domain)
                            .then(eventPublisher.publish(new UserPresenceEvent.UserPresenceChangedEvent(domain.getId(), domain.getUserId(), domain.getPresence(), domain.getLastSeen())))
                            .thenReturn(domain);
                }
        ).doOnSubscribe(subscription ->
                logger.trace("changing user {} presence {} {}", domain.getUserId(), domain.getPresence(), newPresence)
        ).flatMap(Function.identity()).doOnSuccess(d ->
                logger.trace("changed user: {} presence to: {}", d.getUserId(), d.getPresence())
        ).doOnError(e ->
                logger.error("exception occurred while changing user {} presence {} {}, exception: {}", domain.getUserId(), domain.getPresence(), newPresence, e.toString())
        );

    }
}
