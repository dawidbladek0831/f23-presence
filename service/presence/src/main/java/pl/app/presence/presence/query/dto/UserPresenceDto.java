package pl.app.presence.presence.query.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import pl.app.presence.presence.application.domain.model.Presence;

import java.time.Instant;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class UserPresenceDto {
    private String userId;
    private Presence presence;
    private Instant lastSeen;
}
