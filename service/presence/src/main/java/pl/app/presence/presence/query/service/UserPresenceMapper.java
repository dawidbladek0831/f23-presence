package pl.app.presence.presence.query.service;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.modelmapper.ModelMapper;
import org.springframework.stereotype.Component;
import pl.app.common.mapper.BaseMapper;
import pl.app.presence.presence.application.domain.model.UserPresence;
import pl.app.presence.presence.query.dto.UserPresenceDto;

@Component
@RequiredArgsConstructor
public class UserPresenceMapper extends BaseMapper {
    private final ModelMapper modelMapper;

    @PostConstruct
    void init() {
        addMapper(UserPresence.class, UserPresenceDto.class, e -> modelMapper.map(e, UserPresenceDto.class));
    }

}
