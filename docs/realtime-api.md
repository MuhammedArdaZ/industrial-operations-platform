# Real-Time API (STOMP over WebSocket)

This document is for frontend developers who connect a browser to the live alert and machine-state stream. It describes how to connect, what is pushed, and what the client must do to stay correct. The design reasons are in [ADR-013](adr/ADR-013-realtime-push-over-stomp.md).

The REST API is documented separately and generated from the code: Swagger UI at `http://localhost:8080/swagger-ui.html`, raw OpenAPI at `http://localhost:8080/v3/api-docs`. The WebSocket endpoint does not appear there, because OpenAPI describes request/response HTTP calls, not a push stream.

## How the pieces fit

The operator opens the dashboard page in a browser. The page's code then talks to the backend through two channels:

| Channel | Address | Direction | Used for |
|---|---|---|---|
| REST | `http://localhost:8080/api/v1/...` | Browser asks, backend answers | Initial state (snapshot), re-reads, operator actions such as acknowledge |
| WebSocket | `ws://localhost:8080/ws` | Backend pushes | Changes committed after the snapshot was taken |

The operator never types the WebSocket address; the page opens it in the background. **Acknowledging an alert is a REST call** (`POST /api/v1/alerts/{alertId}/acknowledge`), not a WebSocket message. The WebSocket is receive-only for browsers.

## Connecting

- **Endpoint:** `ws://<host>:8080/ws`
- **Protocol:** STOMP 1.2 over plain WebSocket. There is no SockJS fallback, so use a native WebSocket STOMP client (for example `@stomp/stompjs` with `brokerURL`), not a SockJS client.
- **Allowed origins:** the handshake is accepted only from origins listed in `REALTIME_ALLOWED_ORIGINS` (default `http://localhost:5173`, the Vite dev server). Any other browser origin gets HTTP 403 during the handshake. Browsers set the `Origin` header themselves.
- **No authentication.** The origin check blocks other web pages, not other clients: a client that sends no `Origin` header (curl, a script) can still connect. See ADR-013, "Limits and known gaps".
- **Heartbeats are disabled.** The server answers `CONNECTED` with `heart-beat:0,0`. A dead connection is noticed only when the socket closes.

## Topics

| Destination | Payload | Sent when |
|---|---|---|
| `/topic/alerts` | `AlertEvent` | An alert is created, updated, acknowledged or resolved |
| `/topic/machine-states` | `MachineStateEvent` | A machine's latest-state projection changes |

Every subscriber receives every message on a topic; there is no per-machine filtering yet. Subscribe to these exact names. A subscription to any other destination under `/topic/` (for example a typo such as `/topic/alert`) is accepted without error but never receives anything.

## Payloads

Payloads are JSON. Formats, pinned by `RealtimeWebSocketIntegrationTest`:

- timestamps are ISO-8601 strings in UTC (`"2026-12-11T10:15:30Z"`),
- decimal values are JSON numbers (`95.50`), not strings,
- enums are sent by name (`"HIGH_TEMPERATURE"`),
- fields without a value are present with `null`, never omitted.

### `AlertEvent` (`/topic/alerts`)

```json
{
  "eventType": "CREATED",
  "alertId": "11111111-1111-1111-1111-111111111111",
  "machineId": "22222222-2222-2222-2222-222222222222",
  "sensorId": "sensor-temp-01",
  "ruleType": "HIGH_TEMPERATURE",
  "severity": "CRITICAL",
  "status": "ACTIVE",
  "currentValue": 95.50,
  "thresholdValue": 90.00,
  "triggeredAt": "2026-12-11T10:15:30Z",
  "acknowledgedAt": null,
  "resolvedAt": null,
  "version": 3
}
```

| Field | Notes |
|---|---|
| `eventType` | `CREATED`, `UPDATED` (a new breaching reading changed `currentValue`), `ACKNOWLEDGED`, `RESOLVED` |
| `status` | `ACTIVE`, `ACKNOWLEDGED` or `RESOLVED`, the alert's state after this change |
| `currentValue` | Latest breaching reading; changes with every `UPDATED` event |
| `acknowledgedAt` | `null` while `ACTIVE`, and on `RESOLVED` alerts that were resolved without being acknowledged |
| `resolvedAt` | `null` until `RESOLVED` |
| `version` | Increases with every committed change of this alert; see "Client responsibilities" |

**Differences from the REST `AlertResponse`** (returned by `GET /api/v1/alerts`), which matter when merging the snapshot with pushed events:

- The identifier is `id` in `AlertResponse` and `alertId` in `AlertEvent`. Match on `response.id === event.alertId`.
- `eventType` exists only in the event.
- `message` exists only in the REST response. It is written once, when the alert is created, and is not updated when `currentValue` changes, so after an `UPDATED` event it can show an older value than `currentValue`. Build display text from `ruleType` and `currentValue` instead.

### `MachineStateEvent` (`/topic/machine-states`)

```json
{
  "machineId": "22222222-2222-2222-2222-222222222222",
  "sensorId": "sensor-temp-01",
  "occurredAt": "2026-12-11T10:15:30Z",
  "receivedAt": "2026-12-11T10:15:30.250Z",
  "temperature": 72.40,
  "vibration": 0.35,
  "version": 41
}
```

| Field | Notes |
|---|---|
| `occurredAt` | When the sensor took the reading (device clock) |
| `receivedAt` | When the platform received it (server clock) |
| `version` | Increases by exactly one for each committed update of this machine's state |

The REST snapshot (`GET /api/v1/machine-states`, `MachineLatestStateResponse`) carries the same fields plus internal identifiers (`telemetryId`, `eventId`, `sourceMessageId`) that the event leaves out. Match on `machineId`.

## What the client may send

Only `CONNECT` (or `STOMP`), `SUBSCRIBE`, `UNSUBSCRIBE`, `DISCONNECT` and heartbeats. Any other frame, in particular `SEND`, is rejected with a STOMP `ERROR` frame whose `message` header is `Client frame not permitted.`. Do not keep using a session after an `ERROR` frame; reconnect.

The reason: a `SEND` to `/topic/alerts` would be routed straight to the broker and delivered to every operator, so anyone could display a fake alert that never passed through the telemetry pipeline or the database.

## Client responsibilities

Push delivery is best-effort. A message can be lost (connection drop, server restart, the session being closed as too slow) and messages for the same session can arrive out of order. REST is the source of truth. A correct client:

1. **Loads a snapshot on every connect and reconnect**, then applies pushed events on top of it:
   - `GET /api/v1/alerts?status=ACTIVE,ACKNOWLEDGED` for open alerts,
   - `GET /api/v1/machine-states` for every machine's latest state.

   Subscribe first, then load the snapshot, and buffer events that arrive while it loads. Otherwise a change committed between the two is missed.
2. **Drops stale events.** Keep the last `version` seen per alert (`alertId`) and per machine (`machineId`). Ignore an event whose `version` is less than or equal to it. This also covers the case where the event for your own acknowledge arrives before, or after, the REST response.
3. **Applies alert events as upserts, keyed by `alertId`.** Every `AlertEvent` carries the alert's full current state (all fields except `message`), not a change relative to the previous event. Treat each event as "this is the alert now": update the alert if you know it, insert it if you do not and its `status` is `ACTIVE` or `ACKNOWLEDGED`, and remove it from the open list when `status` is `RESOLVED`. An `UPDATED` or `ACKNOWLEDGED` event for an unknown `alertId` is therefore not an error: it usually means the `CREATED` event was missed, and inserting it repairs that. For a `RESOLVED` event about an unknown alert, insert nothing but still record its `version`, so a delayed older event cannot make the closed alert reappear.
4. **Detects gaps in machine state.** `MachineStateEvent.version` increases by one per committed update, so a jump (41 to 44) means events were missed. Re-read that machine over REST (`GET /api/v1/machines/{machineId}/latest-state`).
5. **Re-reads the open-alert list periodically.** A missed `CREATED` event cannot be detected from versions, because the client has never seen that alert. While the breach continues, the next `UPDATED` event (sent for every reading at or above the trigger threshold) repairs it through rule 3. No further event arrives, though, if the sensor goes silent or the reading settles inside the hysteresis band (for temperature, 85.0 °C to below 90.0 °C): the alert stays open and nothing is pushed. Re-read the list after every reconnect and on a timer.
6. **Reconnects when the server closes the connection.** Close status **4500** (`SESSION_NOT_RELIABLE`) means the browser fell behind: one socket write was stuck longer than `REALTIME_SEND_TIME_LIMIT` (default 10 s), or the messages queued behind it exceeded `REALTIME_SEND_BUFFER_SIZE_LIMIT` (default 512 KB). Queued messages for that session are dropped. Reconnect and go back to step 1.

## Example (browser, `@stomp/stompjs`)

A minimal sketch of the flow above. Snapshot buffering, version tracking and gap detection are left to the application.

```js
import { Client } from "@stomp/stompjs";

const client = new Client({
  brokerURL: "ws://localhost:8080/ws",
  reconnectDelay: 5000,
  onConnect: async () => {
    client.subscribe("/topic/alerts", (frame) => {
      const event = JSON.parse(frame.body);
      applyAlertEvent(event);        // drop if event.version <= known version for event.alertId
    });
    client.subscribe("/topic/machine-states", (frame) => {
      const event = JSON.parse(frame.body);
      applyMachineStateEvent(event); // drop stale, re-read the machine on a version gap
    });
    await loadSnapshot();            // REST: open alerts + machine states
  },
  onStompError: (frame) => console.error("STOMP error:", frame.headers.message),
  onWebSocketClose: (event) => console.warn("WebSocket closed:", event.code),
});

client.activate();
```

## Known gaps

- **REST has no CORS configuration.** A page served from `http://localhost:5173` can open the WebSocket (it is covered by the origin allowlist above), but the browser blocks its `fetch` calls to `http://localhost:8080/api/...`. This repository's frontend avoids the problem in development by proxying `/api` and `/ws` through the Vite dev server (`frontend/vite.config.ts`), so the page and the API share one origin. A client served from any other origin still needs a CORS mapping on the backend. How the built frontend is served in production is not decided yet.
- **Single backend instance only.** The broker runs in memory, so with two instances a browser would see only the changes made on the instance it is connected to (ADR-013, "Scaling path").
- **No machine-level filtering.** Every browser receives every machine's updates.
