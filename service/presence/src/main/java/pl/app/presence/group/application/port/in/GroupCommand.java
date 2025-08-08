package pl.app.presence.group.application.port.in;

import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.user_status.application.domain.model.Status;

import java.time.Instant;

public interface GroupCommand {

    record AddGroupMemberCommand(
            String domainObjectType,
            String domainObjectId,
            String userId
    ) {
    }

    record RemoveGroupMemberCommand(
            String domainObjectType,
            String domainObjectId,
            String userId
    ) {
    }

    record ChangeGroupMemberStatusCommand(
            String domainObjectType,
            String domainObjectId,
            String userId,

            Presence presence,
            Instant lastSeen,
            Status status,
            String customMessage
    ) {
    }
}