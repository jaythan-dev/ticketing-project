package com.ticketing.ticket;

import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Liga o agendamento, usado pela expiração de reservas. */
@Configuration
@EnableScheduling
public class SchedulingConfig {
}
