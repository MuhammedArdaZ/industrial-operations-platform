import { useEffect, useState } from 'react'
import { Client } from '@stomp/stompjs'

type Alert = { id: string; status: string }

type AlertEvent = { alertId: string; status: string; version: number }

function applyEvent(alerts: Alert[], event: AlertEvent): Alert[] {
  const others = alerts.filter((a) => a.id !== event.alertId)
  if (event.status === 'RESOLVED') {
    return others
  }
  return [...others, { id: event.alertId, status: event.status }]
}

function App() {
  const [alerts, setAlerts] = useState<Alert[] | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [connected, setConnected] = useState(false)

  useEffect(() => {
    const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws'
    async function load() {
      const response = await fetch('/api/v1/alerts?status=ACTIVE,ACKNOWLEDGED')
      if (!response.ok){
        throw new Error(`HTTP ${response.status}`)
      }
      const data = await response.json()
      setAlerts(data)
      setError(null)
    }

    const client = new Client({
      brokerURL: `${protocol}://${window.location.host}/ws`,
      reconnectDelay: 5000,
      onConnect: () => {
        setConnected(true)
        
        client.subscribe('/topic/alerts', (message) => {
          const event: AlertEvent = JSON.parse(message.body)
          setAlerts((prev) => (prev === null ? prev : applyEvent(prev, event)))
        })
        load().catch(e => setError(String(e)))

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
