package pl.app.presence.presence.application.domain.model;

import org.bson.types.ObjectId;
import pl.app.common.event.Event;

import java.time.Instant;

public interface UserPresenceEvent {
    record UserPresenceChangedEvent(
            ObjectId id,
            String userId,
            Presence presence,
            Instant lastSeen
    ) implements Event {
    }
}
