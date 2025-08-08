package pl.app.presence.group_member.application.port.in;

public interface GroupMemberCommand {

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