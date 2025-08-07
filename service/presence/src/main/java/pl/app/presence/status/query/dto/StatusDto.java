package pl.app.presence.status.query.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.user_status.application.domain.model.Status;

import java.time.Instant;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class StatusDto {
    private String userId;
    private Presence presence;
    private Instant lastSeen;
    private Status status;
    private String customMessage;
}
