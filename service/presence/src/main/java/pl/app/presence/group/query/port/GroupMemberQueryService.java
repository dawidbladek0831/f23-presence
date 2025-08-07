package pl.app.presence.group.query.port;

import pl.app.presence.group.application.domain.model.GroupMember;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface GroupMemberQueryService {

    Mono<GroupMember> fetchBy(String userId, String domainObjectType, String domainObjectId);

    Flux<GroupMember> fetchAllBy(String userId);

    Flux<GroupMember> fetchAllBy(String domainObjectType, String domainObjectId);

    Flux<GroupMember> fetchAllBy(String userId, String domainObjectType, String domainObjectId, String cursor, Integer pageSize);
}
