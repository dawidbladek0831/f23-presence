package pl.app.presence.user_status.application.port.in;

import pl.app.presence.user_status.application.domain.model.Status;

public interface UserStatusCommand {

    record UpsertUserStatusCommand(
            String userId,
            Status.Type status,
            String customMessage
    ) {
    }
}