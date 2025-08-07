package pl.app.presence.user_status.application.domain.model;

import pl.app.common.exception.NotFoundException;
import pl.app.common.exception.ValidationException;

import java.text.MessageFormat;

public interface UserStatusException {
    class NotFoundUserStatusException extends NotFoundException {
        public NotFoundUserStatusException() {
            super("not user status");
        }

        public NotFoundUserStatusException(String message) {
            super(message);
        }
    }
}
