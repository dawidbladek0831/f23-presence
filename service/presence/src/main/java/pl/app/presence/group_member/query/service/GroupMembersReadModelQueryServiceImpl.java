package pl.app.presence.group_member.query.service;

import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.query.model.GroupMembersReadModel;
import pl.app.presence.group_member.query.port.GroupMembersReadModelQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
class GroupMembersReadModelQueryServiceImpl implements GroupMembersReadModelQueryService {
    private final ReactiveMongoTemplate mongoTemplate;

    @Override
    public Mono<GroupMembersReadModel> fetchBy(String domainObjectType, String domainObjectId) {
        return mongoTemplate.query(GroupMembersReadModel.class)
                .matching(Query.query(Criteria
                        .where("domainObjectType").is(domainObjectType)
                        .and("domainObjectId").is(domainObjectId)
                )).one()
                .defaultIfEmpty(new GroupMembersReadModel(domainObjectType, domainObjectId));
    }

    @Override
    public Flux<GroupMember> fetchGroupMemberBy(String domainObjectType, String domainObjectId) {
        return fetchBy(domainObjectType, domainObjectId)
                .flatMapIterable(readModel ->
                        readModel.getMembers().stream().map(userId ->
                                new GroupMember(domainObjectType, domainObjectId, userId)
                        ).toList()
                );
    }
}
