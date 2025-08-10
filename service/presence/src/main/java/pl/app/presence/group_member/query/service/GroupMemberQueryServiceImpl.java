package pl.app.presence.group_member.query.service;

import lombok.RequiredArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.application.domain.model.GroupMemberException;
import pl.app.presence.group_member.query.port.GroupMemberQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Objects;

@Component
@RequiredArgsConstructor
class GroupMemberQueryServiceImpl implements GroupMemberQueryService {
    private final ReactiveMongoTemplate mongoTemplate;

    @Override
    public Mono<GroupMember> fetchBy(String userId, String domainObjectType, String domainObjectId) {
        return mongoTemplate.query(GroupMember.class)
                .matching(Query.query(Criteria
                        .where("domainObjectType").is(domainObjectType)
                        .and("domainObjectId").is(domainObjectId)
                        .and("userId").is(userId)
                )).one()
                .switchIfEmpty(Mono.error(GroupMemberException.NotFoundGroupMemberException::new));
    }

    @Override
    public Flux<GroupMember> fetchAllBy(String userId) {
        return mongoTemplate.query(GroupMember.class)
                .matching(Query.query(Criteria
                        .where("userId").is(userId)
                )).all();
    }

    @Override
    public Flux<GroupMember> fetchAllBy(String domainObjectType, String domainObjectId) {
        return mongoTemplate.query(GroupMember.class)
                .matching(Query.query(Criteria
                        .where("domainObjectType").is(domainObjectType)
                        .and("domainObjectId").is(domainObjectId)
                )).all();
    }

    @Override
    public Flux<GroupMember> fetchAllBy(String userId, String domainObjectType, String domainObjectId, String cursor, Integer pageSize) {
        Criteria criteria = new Criteria();

        if (Objects.nonNull(domainObjectType)) {
            criteria = criteria.and("domainObjectType").is(domainObjectType);
        }
        if (Objects.nonNull(domainObjectId)) {
            criteria = criteria.and("domainObjectId").is(domainObjectId);
        }
        if (Objects.nonNull(userId)) {
            criteria = criteria.and("userId").is(userId);
        }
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
        return mongoTemplate.query(GroupMember.class)
                .matching(query)
                .all();
    }


}
