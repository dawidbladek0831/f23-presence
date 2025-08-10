package pl.app.presence.presence.application.domain.model;

import pl.app.common.exception.NotFoundException;

public interface UserPresenceException {
    class NotFoundUserPresenceException extends NotFoundException {
        public NotFoundUserPresenceException() {
            super("not user presence");
        }

        public NotFoundUserPresenceException(String message) {
            super(message);
        }
    }
}
