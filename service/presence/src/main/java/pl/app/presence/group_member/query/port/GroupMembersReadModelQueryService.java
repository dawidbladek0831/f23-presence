package pl.app.presence.group_member.query.port;

import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.query.model.GroupMembersReadModel;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface GroupMembersReadModelQueryService {

    Mono<GroupMembersReadModel> fetchBy(String domainObjectType, String domainObjectId);

    Flux<GroupMember> fetchGroupMemberBy(String domainObjectType, String domainObjectId);
}
