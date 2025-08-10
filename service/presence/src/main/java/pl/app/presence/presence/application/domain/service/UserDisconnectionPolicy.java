package pl.app.presence.presence.application.domain.service;

import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.presence.application.domain.model.UserPresence;
import pl.app.presence.presence.application.port.in.UserPresenceCommand;
import pl.app.presence.presence.application.port.in.UserPresenceService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

@Component
@RequiredArgsConstructor
class UserDisconnectionPolicy {
    private static final Logger logger = LoggerFactory.getLogger(UserDisconnectionPolicy.class);
    private final ReactiveMongoTemplate mongoTemplate;
    private final UserPresenceService service;
    private final PolicyProperties properties;

    @Scheduled(fixedDelay = 30_000)
    public void scheduleTask() {
        logger.trace("UserDisconnectionPolicy process starting...");
        fetchAll().flatMap(domain ->
                        service.upsert(new UserPresenceCommand.UpsertPresenceCommand(domain.getUserId(), Presence.OFFLINE))
                                .onErrorResume(e -> {
                                    logger.error("exception occurred while changing user presence: {}, exception: {}", domain.getUserId(), e.toString());
                                    return Mono.empty();
                                })
                )
                .collectList()
                .doOnSuccess(list ->
                        logger.debug("UserDisconnectionPolicy process ended, logged out: {} users", list.size())
                ).block();
    }

    private Flux<UserPresence> fetchAll() {
        return mongoTemplate.query(UserPresence.class)
                .matching(Query.query(Criteria
                        .where("presence").in(Presence.IDLE, Presence.ONLINE)
                        .and("lastSeen").lt(Instant.now().minus(properties.getDuration(), ChronoUnit.SECONDS))
                )).all();
    }

    @Data
    @Component
    @ConfigurationProperties(prefix = "app.presence.policy.user-disconnection-policy")
    static class PolicyProperties {
        private Integer duration = 5 * 60;
    }
}
