package com.example.main;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.example.main.events.OutboxPoller;
import com.example.main.repository.OutboxEventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.KafkaTemplate;

class OutboxPollerConditionTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withBean(OutboxEventRepository.class, () -> mock(OutboxEventRepository.class))
            .withBean(KafkaTemplate.class, () -> mock(KafkaTemplate.class))
            .withUserConfiguration(OutboxPoller.class);

    @Test
    void outboxPollerIsEnabledByDefault() {
        runner.run(ctx -> assertThat(ctx).hasSingleBean(OutboxPoller.class));
    }

    @Test
    void outboxPollerIsDisabledWhenCdcTurnsItOff() {
        runner.withPropertyValues("outbox.poller.enabled=false")
                .run(ctx -> assertThat(ctx).doesNotHaveBean(OutboxPoller.class));
    }
}
