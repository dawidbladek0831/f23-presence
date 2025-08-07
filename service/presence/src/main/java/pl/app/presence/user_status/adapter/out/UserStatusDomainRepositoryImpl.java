package pl.app.presence.user_status.adapter.out;

import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import pl.app.presence.user_status.application.domain.model.UserStatus;
import pl.app.presence.user_status.application.domain.model.UserStatusException;
import pl.app.presence.user_status.application.port.out.UserStatusDomainRepository;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
class UserStatusDomainRepositoryImpl implements UserStatusDomainRepository {
    private final ReactiveMongoTemplate mongoTemplate;

    @Override
    public Mono<UserStatus> fetch(String userId) {
        return mongoTemplate.query(UserStatus.class)
                .matching(Query.query(Criteria
                        .where("userId").is(userId)
                )).one()
                .switchIfEmpty(Mono.error(UserStatusException.NotFoundUserStatusException::new));
    }
}
