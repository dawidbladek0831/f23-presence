package pl.app.presence.presence.application.domain.model;

import org.bson.types.ObjectId;
import pl.app.common.event.Event;

public interface UserPresenceEvent {
    record UserPresenceChangedEvent(
            ObjectId id,
            String userId,
            Presence presence
    ) implements Event {
    }
}
