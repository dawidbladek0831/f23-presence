package pl.app.presence.user_status.query.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.bson.types.ObjectId;
import pl.app.presence.user_status.application.domain.model.Status;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class UserStatusDto {
    private String userId;
    private Status status;
    private String customMessage;
}
