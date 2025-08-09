package pl.app.presence.presence.application.port.in;

import jakarta.validation.constraints.NotNull;
import pl.app.presence.presence.application.domain.model.Presence;

public interface UserPresenceCommand {
    record ProcessHeartbeatCommand(
            @NotNull String userId,
            @NotNull Presence presence
    ) {
    }

    record UpsertPresenceCommand(
            String userId,
            Presence presence
    ) {
    }
}