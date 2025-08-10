package pl.app.presence.group_member.application.domain.model;

import org.bson.types.ObjectId;
import pl.app.common.event.DomainObjectEvent;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.user_status.application.domain.model.Status;

import java.time.Instant;
import java.util.List;

public interface GroupMemberEvent {
    record GroupMemberAddedEvent(
            ObjectId id,
            String domainObjectType,
            String domainObjectId,
            String userId
    ) implements DomainObjectEvent {
    }

    record GroupMemberRemovedEvent(
            ObjectId id,
            String domainObjectType,
            String domainObjectId,
            String userId
    ) implements DomainObjectEvent {
    }

    record GroupMemberStatusChangedEvent(
            ObjectId id,
            String domainObjectType,
            String domainObjectId,
            String userId,
            Presence presence,
            Instant lastSeen,
            Status status,
            String customMessage
    ) implements DomainObjectEvent {
    }

    record AggregatedGroupMembersStatusChangedEvent(
            String domainObjectType,
            String domainObjectId,
            List<Member> members
    ) {
        public record Member(
                String userId,
                Presence presence,
                Instant lastSeen,
                Status status,
                String customMessage
        ) {
        }
    }

    record AddGroupMemberRequestedEvent(
            ObjectId id,
            String domainObjectType,
            String domainObjectId,
            String userId
    ) implements DomainObjectEvent {
    }

    record RemoveGroupMemberRequestedEvent(
            ObjectId id,
            String domainObjectType,
            String domainObjectId,
            String userId
    ) implements DomainObjectEvent {
    }
}