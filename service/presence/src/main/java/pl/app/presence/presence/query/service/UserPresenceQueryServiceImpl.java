package pl.app.presence.presence.query.service;

import lombok.RequiredArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.presence.application.domain.model.UserPresence;
import pl.app.presence.presence.query.dto.UserPresenceDto;
import pl.app.presence.presence.query.port.UserPresenceQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;

@Component
@RequiredArgsConstructor
class UserPresenceQueryServiceImpl implements UserPresenceQueryService {
    private final ReactiveMongoTemplate mongoTemplate;
    private final UserPresenceMapper mapper;

    @Override
    public Mono<UserPresenceDto> fetchBy(String userId) {
        return mongoTemplate.query(UserPresence.class)
                .matching(Query.query(Criteria
                        .where("userId").is(userId)
                )).one()
                .defaultIfEmpty(new UserPresence(userId, Presence.OFFLINE, Instant.now().minus(1, ChronoUnit.DAYS)))
                .map(e -> mapper.map(e, UserPresenceDto.class));
    }

    @Override
    public Flux<UserPresenceDto> fetchAll() {
        return mongoTemplate.query(UserPresence.class)
                .all()
                .map(e -> mapper.map(e, UserPresenceDto.class));
    }

    @Override
    public Flux<UserPresenceDto> fetchAll(String cursor, Integer pageSize) {
        Criteria criteria = new Criteria();

        if (Objects.nonNull(cursor)) {
            if (ObjectId.isValid(cursor)) {
                criteria = criteria.and("_id").gt(new ObjectId(cursor));
            }
        }
        if (Objects.isNull(pageSize)) {
            pageSize = 50;
        }
        Query query = Query.query(criteria).limit(pageSize)
                .with(Sort.by(Sort.Direction.ASC, "_id"));
        return mongoTemplate.query(UserPresence.class)
                .matching(query)
                .all()
                .map(e -> mapper.map(e, UserPresenceDto.class));
    }

}
