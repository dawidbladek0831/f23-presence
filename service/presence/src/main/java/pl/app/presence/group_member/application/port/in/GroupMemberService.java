package pl.app.presence.group_member.application.port.in;

import pl.app.presence.group_member.application.domain.model.GroupMember;
import reactor.core.publisher.Mono;

public interface GroupMemberService {
    Mono<GroupMember> add(GroupMemberCommand.AddGroupMemberCommand command);

    Mono<GroupMember> remove(GroupMemberCommand.RemoveGroupMemberCommand command);
}