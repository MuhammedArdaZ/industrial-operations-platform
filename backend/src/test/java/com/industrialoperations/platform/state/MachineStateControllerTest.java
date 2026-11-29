package com.industrialoperations.platform.state;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;

import com.industrialoperations.platform.common.Measurements;

@WebMvcTest(MachineStateController.class)
class MachineStateControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private MachineStateService machineStateService;

    @Test
    void shouldReturnLatestStateSuccessfully() throws Exception {
        UUID machineId = UUID.randomUUID();
        UUID telemetryId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        MachineLatestState state = new MachineLatestState(
                machineId,
                telemetryId,
                eventId,
                "msg-state-1",
                "SENSOR-01",
                Instant.parse("2026-09-16T12:00:00Z"),
                Instant.parse("2026-09-16T12:00:01Z"),
                new Measurements(new BigDecimal("68.40"), new BigDecimal("0.021")));

        // @Version is assigned by Hibernate on persist; set it here to simulate a loaded entity.
        ReflectionTestUtils.setField(state, "version", 4L);

        when(machineStateService.getLatestState(machineId)).thenReturn(state);

        mockMvc.perform(get("/api/v1/machines/{machineId}/latest-state", machineId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.machineId").value(machineId.toString()))
                .andExpect(jsonPath("$.telemetryId").value(telemetryId.toString()))
                .andExpect(jsonPath("$.sensorId").value("SENSOR-01"))
                .andExpect(jsonPath("$.temperature").value(68.40))
                .andExpect(jsonPath("$.vibration").value(0.021))
                .andExpect(jsonPath("$.version").value(4));
    }

    @Test
    void shouldReturn404WhenStateNotFound() throws Exception {
        UUID unknownId = UUID.randomUUID();
        when(machineStateService.getLatestState(unknownId))
                .thenThrow(new MachineStateNotFoundException("No state found"));

        mockMvc.perform(get("/api/v1/machines/{machineId}/latest-state", unknownId))
                .andExpect(status().isNotFound());
    }

    @Test
    void shouldReturnAllLatestStatesInServiceOrderWithVersion() throws Exception {
        UUID firstMachineId = UUID.fromString("11111111-1111-1111-1111-111111111111");
        UUID secondMachineId = UUID.fromString("22222222-2222-2222-2222-222222222222");

        MachineLatestState first = state(firstMachineId, "SENSOR-01", 3L);
        MachineLatestState second = state(secondMachineId, "SENSOR-02", 0L);

        when(machineStateService.getAllLatestStates()).thenReturn(List.of(first, second));

        mockMvc.perform(get("/api/v1/machine-states"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].machineId").value(firstMachineId.toString()))
                .andExpect(jsonPath("$[0].sensorId").value("SENSOR-01"))
                .andExpect(jsonPath("$[0].version").value(3))
                .andExpect(jsonPath("$[1].machineId").value(secondMachineId.toString()))
                .andExpect(jsonPath("$[1].version").value(0));
    }

    @Test
    void shouldReturnEmptyArrayWhenNoStatesExist() throws Exception {
        when(machineStateService.getAllLatestStates()).thenReturn(List.of());

        mockMvc.perform(get("/api/v1/machine-states"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$").isArray())
                .andExpect(jsonPath("$.length()").value(0));
    }

    private static MachineLatestState state(UUID machineId, String sensorId, long version) {
        MachineLatestState state = new MachineLatestState(
                machineId,
                UUID.randomUUID(),
                UUID.randomUUID(),
                "msg-" + sensorId,
                sensorId,
                Instant.parse("2026-09-16T12:00:00Z"),
                Instant.parse("2026-09-16T12:00:01Z"),
                new Measurements(new BigDecimal("68.40"), new BigDecimal("0.021")));
        ReflectionTestUtils.setField(state, "version", version);
        return state;
    }
}
