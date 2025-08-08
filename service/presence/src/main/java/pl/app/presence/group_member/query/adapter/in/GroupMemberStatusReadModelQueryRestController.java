package pl.app.presence.group_member.query.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import pl.app.presence.group_member.query.model.GroupMemberStatusReadModel;
import pl.app.presence.group_member.query.port.GroupMemberStatusReadModelQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(GroupMemberStatusReadModelQueryRestController.resourcePath)
@RequiredArgsConstructor
class GroupMemberStatusReadModelQueryRestController {
    public static final String resourceName = "group-member-statuses";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final GroupMemberStatusReadModelQueryService queryService;

    @GetMapping
    Mono<ResponseEntity<Flux<GroupMemberStatusReadModel>>> fetchAllBy(
            @RequestParam(required = false) String userId,
            @RequestParam(required = false) String domainObjectType,
            @RequestParam(required = false) String domainObjectId,
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false) Integer pageSize
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchAllBy(userId, domainObjectType, domainObjectId, cursor, pageSize)));
    }
}
