package pl.app.presence.presence.application.port.in;

import pl.app.presence.presence.application.domain.model.UserPresence;
import reactor.core.publisher.Mono;

public interface UserPresenceService {
    Mono<UserPresence> upsert(UserPresenceCommand.UpsertPresenceCommand command);
}