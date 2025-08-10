package pl.app.presence.group_member.query.port;

import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.query.model.MemberGroupsReadModel;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface MemberGroupsReadModelQueryService {

    Mono<MemberGroupsReadModel> fetchBy(String userId);

    Flux<GroupMember> fetchGroupMemberBy(String userId);
}
