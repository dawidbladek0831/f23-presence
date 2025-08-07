package pl.app.presence.group.application.domain.model;

import org.bson.types.ObjectId;
import pl.app.common.event.DomainObjectEvent;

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
}
