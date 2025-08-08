package pl.app.presence.group_member.application.port.out;

import pl.app.presence.group_member.application.domain.model.GroupMember;
import reactor.core.publisher.Mono;

public interface GroupMemberDomainRepository {
    Mono<GroupMember> fetchByDomainObjectAndUser(String domainObjectType, String domainObjectId, String userId);

    Mono<GroupMember> save(GroupMember domain);

    Mono<GroupMember> remove(GroupMember domain);
}
