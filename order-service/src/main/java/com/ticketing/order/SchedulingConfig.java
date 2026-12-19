package com.ticketing.order;

import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Liga o agendamento, usado pelo relay do outbox. */
@Configuration
@EnableScheduling
public class SchedulingConfig {
}
