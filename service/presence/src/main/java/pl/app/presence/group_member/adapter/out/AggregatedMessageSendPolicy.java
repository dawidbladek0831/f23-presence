package pl.app.presence.group_member.adapter.out;

import lombok.Data;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent;
import pl.app.presence.real_time_publisher.application.port.in.RealTimePublisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Component
class AggregatedMessageSendPolicy {
    private static final Logger logger = LoggerFactory.getLogger(AggregatedMessageSendPolicy.class);
    private final Sinks.Many<GroupMemberEvent.GroupMemberStatusChangedEvent> sink = Sinks.many().multicast().onBackpressureBuffer();
    private final RealTimePublisher realTimePublisher;
    private final PolicyProperties policyProperties;

    public AggregatedMessageSendPolicy(RealTimePublisher realTimePublisher, PolicyProperties policyProperties) {
        this.realTimePublisher = realTimePublisher;
        this.policyProperties = policyProperties;
        init();
    }

    private void init() {
        sink.asFlux()
                .groupBy(e -> e.domainObjectType() + ":" + e.domainObjectId())
                .flatMap(groupedFlux -> groupedFlux
                        .bufferTimeout(policyProperties.getMaxBatchSize(), Duration.ofMillis(policyProperties.getBufferingTimespan()))
                        .filter(events -> !events.isEmpty())
                        .flatMap(this::processBatch)
                )
                .subscribe(
                        unused -> logger.info("sent aggregated messages"),
                        error -> logger.error("exception occurred while sending aggregated messages, exception: {}", error.toString())
                );
    }

    public Mono<Void> handle(GroupMemberEvent.GroupMemberStatusChangedEvent event) {
        sink.tryEmitNext(event);
        return Mono.empty();
    }

    private Mono<Void> processBatch(List<GroupMemberEvent.GroupMemberStatusChangedEvent> events) {
        GroupMemberEvent.GroupMemberStatusChangedEvent firstEvent = events.get(0);
        var members = events.stream()
                .collect(Collectors.toMap(
                        GroupMemberEvent.GroupMemberStatusChangedEvent::userId, e -> e,
                        (existing, newEvent) -> newEvent  // LAST WIN
                ))
                .values().stream()
                .map(e -> new GroupMemberEvent.AggregatedGroupMembersStatusChangedEvent.Member(
                        e.userId(), e.presence(), e.lastSeen(), e.status(), e.customMessage()
                )).toList();
        var event = new GroupMemberEvent.AggregatedGroupMembersStatusChangedEvent(
                firstEvent.domainObjectType(), firstEvent.domainObjectId(), members
        );
        return realTimePublisher.publish(firstEvent.domainObjectType(), firstEvent.domainObjectId(), event);
    }

    @Data
    @Component
    @ConfigurationProperties(prefix = "app.group.policy.aggregated-message-send-policy")
    static class PolicyProperties {
        private Integer bufferingTimespan = 30_000;
        private Integer maxBatchSize = 1_0000;
    }
}
