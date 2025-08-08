package pl.app.presence.group_member.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.application.port.in.GroupMemberCommand;
import pl.app.presence.group_member.application.port.in.GroupMemberService;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(GroupMemberRestController.resourcePath)
@RequiredArgsConstructor
class GroupMemberRestController {
    public static final String resourceName = "group-members";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final GroupMemberService service;

    @PutMapping
    Mono<ResponseEntity<GroupMember>> add(
            @RequestBody GroupMemberCommand.AddGroupMemberCommand command
    ) {
        return service.add(command)
                .map(e -> ResponseEntity.status(HttpStatus.OK).body(e));
    }

    @DeleteMapping
    Mono<ResponseEntity<GroupMember>> remove(
            @RequestBody GroupMemberCommand.RemoveGroupMemberCommand command
    ) {
        return service.remove(command)
                .map(e -> ResponseEntity.status(HttpStatus.OK).body(e));
    }

}
