package pl.app.presence.user_status.query.service;

import lombok.RequiredArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import pl.app.presence.user_status.application.domain.model.Status;
import pl.app.presence.user_status.application.domain.model.StatusManager;
import pl.app.presence.user_status.application.domain.model.UserStatus;
import pl.app.presence.user_status.query.dto.UserStatusDto;
import pl.app.presence.user_status.query.port.UserStatusQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Objects;

@Component
@RequiredArgsConstructor
class DomainObjectRatingQueryServiceImpl implements UserStatusQueryService {
    private final ReactiveMongoTemplate mongoTemplate;
    private final UserStatusMapper mapper;

    @Override
    public Mono<UserStatusDto> fetchBy(String userId) {
        return mongoTemplate.query(UserStatus.class)
                .matching(Query.query(Criteria
                        .where("userId").is(userId)
                )).one()
                .defaultIfEmpty(new UserStatus(userId, StatusManager.getInstance(Status.Type.ONLINE), ""))
                .map(e -> mapper.map(e, UserStatusDto.class));
    }

    @Override
    public Flux<UserStatusDto> fetchAll() {
        return mongoTemplate.query(UserStatus.class)
                .all()
                .map(e -> mapper.map(e, UserStatusDto.class));
    }

    @Override
    public Flux<UserStatusDto> fetchAll(String cursor, Integer pageSize) {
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
        return mongoTemplate.query(UserStatus.class)
                .matching(query)
                .all()
                .map(e -> mapper.map(e, UserStatusDto.class));
    }

}
