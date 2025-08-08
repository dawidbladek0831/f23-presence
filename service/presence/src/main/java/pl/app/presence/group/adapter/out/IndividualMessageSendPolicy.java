package pl.app.presence.group.adapter.out;

import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import pl.app.presence.group.application.domain.model.GroupMemberEvent;
import pl.app.presence.real_time_publisher.application.port.in.RealTimePublisher;
import reactor.core.publisher.Mono;

@Component
@RequiredArgsConstructor
class IndividualMessageSendPolicy {
    private static final Logger logger = LoggerFactory.getLogger(IndividualMessageSendPolicy.class);
    private final RealTimePublisher realTimePublisher;

    public Mono<Void> handle(GroupMemberEvent.GroupMemberStatusChangedEvent event) {
        return realTimePublisher.publish(event.domainObjectType(), event.domainObjectId(), event);
    }
}
