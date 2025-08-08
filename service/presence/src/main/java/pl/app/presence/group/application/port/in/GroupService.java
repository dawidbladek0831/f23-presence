package pl.app.presence.group.application.port.in;

import pl.app.presence.group.application.domain.model.GroupMember;
import reactor.core.publisher.Mono;

public interface GroupService {
    Mono<GroupMember> add(GroupCommand.AddGroupMemberCommand command);

    Mono<GroupMember> remove(GroupCommand.RemoveGroupMemberCommand command);

    Mono<GroupMember> changeStatus(GroupCommand.ChangeGroupMemberStatusCommand command);
}