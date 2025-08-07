package pl.app.presence.group.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import pl.app.presence.group.application.domain.model.GroupMember;
import pl.app.presence.group.application.port.in.GroupCommand;
import pl.app.presence.group.application.port.in.GroupService;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(RatingRestController.resourcePath)
@RequiredArgsConstructor
class RatingRestController {
    public static final String resourceName = "group-members";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final GroupService service;

    @PutMapping
    Mono<ResponseEntity<GroupMember>> add(
            @RequestBody GroupCommand.AddGroupMemberCommand command
    ) {
        return service.add(command)
                .map(e -> ResponseEntity.status(HttpStatus.OK).body(e));
    }

    @DeleteMapping
    Mono<ResponseEntity<GroupMember>> remove(
            @RequestBody GroupCommand.RemoveGroupMemberCommand command
    ) {
        return service.remove(command)
                .map(e -> ResponseEntity.status(HttpStatus.OK).body(e));
    }

}
