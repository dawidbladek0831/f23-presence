package pl.app.presence.group.application.port.in;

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
}