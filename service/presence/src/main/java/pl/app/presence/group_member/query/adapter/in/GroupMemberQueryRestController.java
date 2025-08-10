package pl.app.presence.group_member.query.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.query.port.GroupMemberQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(GroupMemberQueryRestController.resourcePath)
@RequiredArgsConstructor
class GroupMemberQueryRestController {
    public static final String resourceName = "group-members";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final GroupMemberQueryService queryService;

    @GetMapping
    Mono<ResponseEntity<Flux<GroupMember>>> fetchAllBy(
            @RequestParam(required = false) String userId,
            @RequestParam(required = false) String domainObjectType,
            @RequestParam(required = false) String domainObjectId,
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false) Integer pageSize
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchAllBy(userId, domainObjectType, domainObjectId, cursor, pageSize)));
    }
}
