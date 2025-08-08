package pl.app.presence.group_member.query.adapter.in;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.query.model.MemberGroupsReadModel;
import pl.app.presence.group_member.query.port.MemberGroupsReadModelQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping(MemberGroupsReadModelQueryRestController.resourcePath)
@RequiredArgsConstructor
class MemberGroupsReadModelQueryRestController {
    public static final String resourceName = "members";
    public static final String resourcePath = "/api/v1/" + resourceName;
    private final MemberGroupsReadModelQueryService queryService;

    @GetMapping("/{userId}")
    Mono<ResponseEntity<Mono<MemberGroupsReadModel>>> fetchBy(
            @PathVariable String userId
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchBy(userId)));
    }

    @GetMapping("/{userId}/groups")
    Mono<ResponseEntity<Flux<GroupMember>>> fetchGroupMemberBy(
            @PathVariable String userId
    ) {
        return Mono.just(ResponseEntity.ok(queryService.fetchGroupMemberBy(userId)));
    }
}
