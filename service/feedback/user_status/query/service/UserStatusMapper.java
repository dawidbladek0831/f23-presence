package pl.app.presence.user_status.query.service;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.modelmapper.ModelMapper;
import org.springframework.stereotype.Component;
import pl.app.common.mapper.BaseMapper;
import pl.app.presence.user_status.application.domain.model.StatusManager;
import pl.app.presence.user_status.application.domain.model.UserStatus;
import pl.app.presence.user_status.query.dto.UserStatusDto;

@Component
@RequiredArgsConstructor
public class UserStatusMapper extends BaseMapper {
    private final ModelMapper modelMapper;

    @PostConstruct
    void init() {
        addMapper(UserStatus.class, UserStatusDto.class, this::mapToUserStatusDto);
    }

    private UserStatusDto mapToUserStatusDto(UserStatus source) {
        return UserStatusDto.builder()
                .userId(source.getUserId())
                .status(StatusManager.getInstance(source.getType()))
                .customMessage(source.getCustomMessage())
                .build();
    }
}
