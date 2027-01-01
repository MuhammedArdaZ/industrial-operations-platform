import { useEffect, useState } from 'react'
import { Client } from '@stomp/stompjs'

type Alert = { id: string; status: string; version: number }

type AlertEvent = { alertId: string; status: string; version: number }

function applyEvent(alerts: Alert[], event: AlertEvent): Alert[] {
  const others = alerts.filter((a) => a.id !== event.alertId)
  if (event.status === 'RESOLVED') {
    return others
  }
  return [...others, { id: event.alertId, status: event.status, version: event.version }]
}

function App() {
  const [alerts, setAlerts] = useState<Alert[] | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [connected, setConnected] = useState(false)

  useEffect(() => {
    const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws'
    let currentConnection = 0

    const client = new Client({
      brokerURL: `${protocol}://${window.location.host}/ws`,
      reconnectDelay: 5000,
      onConnect: () => {
        const connection = ++currentConnection
        // Last version seen per alert. Kept for resolved alerts too, so a late event cannot bring them back.
        const versions = new Map<string, number>()
        // Events that arrive while the snapshot loads; null once the snapshot is applied.
        let buffer: AlertEvent[] | null = []

        function isNew(event: AlertEvent): boolean {
          const known = versions.get(event.alertId)
          if (known !== undefined && event.version <= known) {
            return false
          }
          versions.set(event.alertId, event.version)
          return true
        }

        async function loadSnapshot() {
          const response = await fetch('/api/v1/alerts?status=ACTIVE,ACKNOWLEDGED')
          if (!response.ok) {
            throw new Error(`HTTP ${response.status}`)
          }
          const snapshot: Alert[] = await response.json()
          // A newer connection has started its own snapshot; this one is outdated.
          if (connection !== currentConnection) {
            return
          }
          snapshot.forEach((alert) => versions.set(alert.id, alert.version))
          const merged = (buffer ?? []).filter(isNew).reduce(applyEvent, snapshot)
          buffer = null
          setAlerts(merged)
          setError(null)
        }

        setConnected(true)

        // Subscribe before loading the snapshot, so no change is missed in between.
        client.subscribe('/topic/alerts', (message) => {
          const event: AlertEvent = JSON.parse(message.body)
          if (buffer !== null) {
            buffer.push(event)
          } else if (isNew(event)) {
            setAlerts((prev) => applyEvent(prev ?? [], event))
          }
        })
        loadSnapshot().catch((e) => {
          if (connection === currentConnection) {
            setError(String(e))
          }
        })
      },
      onWebSocketClose: () => {
        setConnected(false)
      },
    })
    
    client.activate()

    return () => {
      client.deactivate()
    }
  }, [])

  return (
    <>
      <p>WebSocket: {connected ? 'connected' : 'disconnected'}</p>
      {error && <p>Error: {error}</p>}
      {alerts === null ? <p>Loading...</p> : <h1>Active Alerts Count: {alerts.length}</h1>}
    </>
  )
}
export default App
