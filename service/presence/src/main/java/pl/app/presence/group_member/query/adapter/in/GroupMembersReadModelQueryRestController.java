package pl.app.presence.group_member.query.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.query.model.GroupMembersReadModel;
import pl.app.presence.group_member.query.port.GroupMembersReadModelQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(GroupMembersReadModelQueryRestController.resourcePath)
@RequiredArgsConstructor
class GroupMembersReadModelQueryRestController {
    public static final String resourceName = "groups";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final GroupMembersReadModelQueryService queryService;

    @GetMapping("/{domainObjectType}/{domainObjectId}")
    Mono<ResponseEntity<Mono<GroupMembersReadModel>>> fetchBy(
            @PathVariable String domainObjectType,
            @PathVariable String domainObjectId
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchBy(domainObjectType, domainObjectId)));
    }

    @GetMapping("/{domainObjectType}/{domainObjectId}/members")
    Mono<ResponseEntity<Flux<GroupMember>>> fetchGroupMemberBy(
            @PathVariable String domainObjectType,
            @PathVariable String domainObjectId
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchGroupMemberBy(domainObjectType, domainObjectId)));
    }
}
