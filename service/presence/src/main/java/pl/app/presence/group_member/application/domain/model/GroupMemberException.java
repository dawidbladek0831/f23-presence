package pl.app.presence.group_member.application.domain.model;

import pl.app.common.exception.NotFoundException;

public interface GroupMemberException {
    class NotFoundGroupMemberException extends NotFoundException {
        public NotFoundGroupMemberException() {
            super("not found group member");
        }

        public NotFoundGroupMemberException(String message) {
            super(message);
        }
    }
}
