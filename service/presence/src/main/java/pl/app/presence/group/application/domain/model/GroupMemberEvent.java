package pl.app.presence.group.application.domain.model;

import org.bson.types.ObjectId;
import pl.app.common.event.DomainObjectEvent;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.user_status.application.domain.model.Status;

import java.time.Instant;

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
}