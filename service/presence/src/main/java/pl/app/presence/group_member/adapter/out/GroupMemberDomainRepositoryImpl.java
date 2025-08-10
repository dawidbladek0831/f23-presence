package pl.app.presence.group_member.adapter.out;

import lombok.RequiredArgsConstructor;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.application.domain.model.GroupMemberException;
import pl.app.presence.group_member.application.port.out.GroupMemberDomainRepository;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
class GroupMemberDomainRepositoryImpl implements GroupMemberDomainRepository {
    private final ReactiveMongoTemplate mongoTemplate;

    @Override
    public Mono<GroupMember> save(GroupMember domain) {
        return mongoTemplate.save(domain);
    }

    @Override
    public Mono<GroupMember> remove(GroupMember domain) {
        return mongoTemplate.remove(domain).thenReturn(domain);
    }

    @Override
    public Mono<GroupMember> fetchByDomainObjectAndUser(String domainObjectType, String domainObjectId, String userId) {
        return mongoTemplate.query(GroupMember.class)
                .matching(Query.query(Criteria
                        .where("domainObjectType").is(domainObjectType)
                        .and("domainObjectId").is(domainObjectId)
                        .and("userId").is(userId)
                )).one()
                .switchIfEmpty(Mono.error(GroupMemberException.NotFoundGroupMemberException::new));
    }
}
