package pl.app.presence.group_member.query.service;

import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.query.model.MemberGroupsReadModel;
import pl.app.presence.group_member.query.port.MemberGroupsReadModelQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
class MemberGroupsReadModelQueryServiceImpl implements MemberGroupsReadModelQueryService {
    private final ReactiveMongoTemplate mongoTemplate;

    @Override
    public Mono<MemberGroupsReadModel> fetchBy(String userId) {
        return mongoTemplate.query(MemberGroupsReadModel.class)
                .matching(Query.query(Criteria
                        .where("userId").is(userId)
                )).one()
                .defaultIfEmpty(new MemberGroupsReadModel(userId));
    }

    @Override
    public Flux<GroupMember> fetchGroupMemberBy(String userId) {
        return fetchBy(userId)
                .flatMapIterable(readModel ->
                        readModel.getGroups().stream().map(group ->
                                new GroupMember(group.getDomainObjectType(), group.getDomainObjectId(), userId)
                        ).toList()
                );
    }
}
