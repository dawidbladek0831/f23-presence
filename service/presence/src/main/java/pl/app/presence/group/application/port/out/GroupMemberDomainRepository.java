package pl.app.presence.group.application.port.out;

import pl.app.presence.group.application.domain.model.GroupMember;
import reactor.core.publisher.Mono;

public interface GroupMemberDomainRepository {
    Mono<GroupMember> fetchByDomainObjectAndUser(String domainObjectType, String domainObjectId, String userId);

    Mono<GroupMember> save(GroupMember domain);

    Mono<GroupMember> remove(GroupMember domain);
}
