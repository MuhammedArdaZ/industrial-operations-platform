import { Client } from '@stomp/stompjs'
import { acknowledgeAlert, fetchMachineName, fetchMachineStates, fetchOpenAlerts } from './api'
import type { Alert, MachineState } from './api'

// Keeps the dashboard data correct: REST snapshot + pushed events (rules: docs/realtime-api.md).
// Plain TypeScript, no React: every change produces a new FeedState and is handed to onChange.

const RECONNECT_DELAY_MS = 5_000
const RESYNC_INTERVAL_MS = 30_000
const RETRY_DELAY_MS = 5_000

export type FeedState = {
  connected: boolean
  error: string | null
  // null until the first snapshot has loaded
  alerts: Alert[] | null
  machines: MachineState[] | null
  machineNames: Record<string, string>
}

export const initialFeedState: FeedState = {
  connected: false,
  error: null,
  alerts: null,
  machines: null,
  machineNames: {},
}

type AlertEvent = Omit<Alert, 'id'> & { alertId: string }

function applyAlert(alerts: Alert[], alert: Alert): Alert[] {
  const others = alerts.filter((a) => a.id !== alert.id)
  return alert.status === 'RESOLVED' ? others : [...others, alert]
}

function applyMachine(machines: MachineState[], machine: MachineState): MachineState[] {
  return [...machines.filter((m) => m.machineId !== machine.machineId), machine]
}

export function startLiveFeed(onChange: (state: FeedState) => void) {
  let state = initialFeedState
  let stopped = false

  // Last version seen per alert and per machine. Entries of resolved alerts are kept,
  // so a late event cannot bring a resolved alert back.
  const alertVersions = new Map<string, number>()
  const machineVersions = new Map<string, number>()

  // Changes received while a snapshot loads; null when no snapshot is loading.
  let duringSync: { alerts: Alert[]; machines: MachineState[] } | null = null
  let latestSync = 0
  let syncTimer: number | undefined

  const requestedNames = new Set<string>()

  function update(change: Partial<FeedState>) {
    if (!stopped) {
      state = { ...state, ...change }
      onChange(state)
    }
  }

  function receiveAlert(alert: Alert) {
    if (alert.version <= (alertVersions.get(alert.id) ?? -1)) {
      return
    }
    alertVersions.set(alert.id, alert.version)
    duringSync?.alerts.push(alert)
    if (state.alerts !== null) {
      update({ alerts: applyAlert(state.alerts, alert) })
    }
  }

  function receiveMachine(machine: MachineState) {
    const known = machineVersions.get(machine.machineId)
    if (known !== undefined && machine.version <= known) {
      return
    }
    machineVersions.set(machine.machineId, machine.version)
    duringSync?.machines.push(machine)
    if (state.machines !== null) {
      update({ machines: applyMachine(state.machines, machine) })
    }
    loadNames([machine.machineId])

    // Machine versions grow by one, so a jump means messages were lost, possibly alert events too.
    if (known !== undefined && machine.version > known + 1 && duringSync === null) {
      void sync()
    }
  }

  // Replaces the whole state with a fresh snapshot, then re-applies what changed while it was loading.
  async function sync() {
    const thisSync = ++latestSync
    window.clearTimeout(syncTimer)
    const changes: NonNullable<typeof duringSync> = { alerts: [], machines: [] }
    duringSync = changes
    let nextSyncIn = RESYNC_INTERVAL_MS

    try {
      const [alerts, machines] = await Promise.all([fetchOpenAlerts(), fetchMachineStates()])
      if (thisSync !== latestSync) {
        return // a newer sync has started; this snapshot is outdated
      }
      const alertsInSnapshot = new Map(alerts.map((a) => [a.id, a.version]))
      const machinesInSnapshot = new Map(machines.map((m) => [m.machineId, m.version]))
      alertsInSnapshot.forEach((version, id) => alertVersions.set(id, Math.max(version, alertVersions.get(id) ?? -1)))
      machinesInSnapshot.forEach((version, id) =>
        machineVersions.set(id, Math.max(version, machineVersions.get(id) ?? -1)),
      )
      update({
        error: null,
        alerts: changes.alerts.filter((a) => a.version > (alertsInSnapshot.get(a.id) ?? -1)).reduce(applyAlert, alerts),
        machines: changes.machines
          .filter((m) => m.version > (machinesInSnapshot.get(m.machineId) ?? -1))
          .reduce(applyMachine, machines),
      })
      loadNames([...alerts, ...machines].map((item) => item.machineId))
    } catch (e) {
      if (thisSync !== latestSync) {
        return
      }
      update({ error: `Could not load data: ${errorMessage(e)}` })
      nextSyncIn = RETRY_DELAY_MS
    }
    duringSync = null
    syncTimer = window.setTimeout(sync, nextSyncIn)
  }

  function cancelSync() {
    latestSync++
    duringSync = null
    window.clearTimeout(syncTimer)
  }

  // Events carry only the machine ID. Names do not change, so each one is fetched once.
  function loadNames(machineIds: string[]) {
    for (const id of machineIds) {
      if (requestedNames.has(id)) {
        continue
      }
      requestedNames.add(id)
      fetchMachineName(id)
        .then((name) => update({ machineNames: { ...state.machineNames, [id]: name } }))
        .catch(() => requestedNames.delete(id)) // the page shows the sensor ID until a later attempt works
    }
  }

  const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws'
  const client = new Client({
    brokerURL: `${protocol}://${window.location.host}/ws`,
    reconnectDelay: RECONNECT_DELAY_MS,
    onConnect: () => {
      update({ connected: true })
      // Subscribe before loading the snapshot, so no change is missed in between.
      client.subscribe('/topic/alerts', (message) => {
        const { alertId, ...rest }: AlertEvent = JSON.parse(message.body)
        receiveAlert({ id: alertId, ...rest })
      })
      client.subscribe('/topic/machine-states', (message) => receiveMachine(JSON.parse(message.body)))
      void sync()
    },
    onWebSocketClose: () => {
      cancelSync()
      update({ connected: false })
    },
    onStompError: (frame) => console.error('STOMP error:', frame.headers.message),
  })
  client.activate()

  return {
    // Rejects with the server's explanation, e.g. when the alert was resolved in the meantime.
    async acknowledge(alertId: string) {
      try {
        receiveAlert(await acknowledgeAlert(alertId))
      } catch (e) {
        if (state.connected) {
          void sync() // show the alert's real state
        }
        throw e
      }
    },
    stop() {
      stopped = true
      cancelSync()
      void client.deactivate()
    },
  }
}

export type LiveFeed = ReturnType<typeof startLiveFeed>

export function errorMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e)
}
