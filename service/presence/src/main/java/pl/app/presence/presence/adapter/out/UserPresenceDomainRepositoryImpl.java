package pl.app.presence.presence.adapter.out;

import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import pl.app.presence.presence.application.domain.model.UserPresence;
import pl.app.presence.presence.application.domain.model.UserPresenceException;
import pl.app.presence.presence.application.port.out.UserPresenceDomainRepository;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
class UserPresenceDomainRepositoryImpl implements UserPresenceDomainRepository {
    private final ReactiveMongoTemplate mongoTemplate;

    @Override
    public Mono<UserPresence> save(UserPresence userStatus) {
        return mongoTemplate.save(userStatus);
    }

    @Override
    public Mono<UserPresence> fetch(String userId) {
        return mongoTemplate.query(UserPresence.class)
                .matching(Query.query(Criteria
                        .where("userId").is(userId)
                )).one()
                .switchIfEmpty(Mono.error(UserPresenceException.NotFoundUserPresenceException::new));
    }
}
