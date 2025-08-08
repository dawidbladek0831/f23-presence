package pl.app.presence.group_member.query.service;

import lombok.RequiredArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import pl.app.presence.group_member.query.model.GroupMemberStatusReadModel;
import pl.app.presence.group_member.query.port.GroupMemberStatusReadModelQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Objects;

@Component
@RequiredArgsConstructor
class GroupMemberStatusReadModelQueryServiceImpl implements GroupMemberStatusReadModelQueryService {
    private final ReactiveMongoTemplate mongoTemplate;

    @Override
    public Mono<GroupMemberStatusReadModel> fetchBy(String userId, String domainObjectType, String domainObjectId) {
        return mongoTemplate.query(GroupMemberStatusReadModel.class)
                .matching(Query.query(Criteria
                        .where("domainObjectType").is(domainObjectType)
                        .and("domainObjectId").is(domainObjectId)
                        .and("userId").is(userId)
                )).one()
                .defaultIfEmpty(new GroupMemberStatusReadModel(null, domainObjectType, domainObjectId, userId));
    }

    @Override
    public Flux<GroupMemberStatusReadModel> fetchAllBy(String userId) {
        return mongoTemplate.query(GroupMemberStatusReadModel.class)
                .matching(Query.query(Criteria
                        .where("userId").is(userId)
                )).all();
    }

    @Override
    public Flux<GroupMemberStatusReadModel> fetchAllBy(String domainObjectType, String domainObjectId) {
        return mongoTemplate.query(GroupMemberStatusReadModel.class)
                .matching(Query.query(Criteria
                        .where("domainObjectType").is(domainObjectType)
                        .and("domainObjectId").is(domainObjectId)
                )).all();
    }

    @Override
    public Flux<GroupMemberStatusReadModel> fetchAllBy(String userId, String domainObjectType, String domainObjectId, String cursor, Integer pageSize) {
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
        return mongoTemplate.query(GroupMemberStatusReadModel.class)
                .matching(query)
                .all();
    }


}
