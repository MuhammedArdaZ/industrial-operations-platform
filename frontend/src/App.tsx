import { useEffect, useState } from 'react'
import { Client } from '@stomp/stompjs'

type Alert = { id: string; status: string }

function App() {
  const [alerts, setAlerts] = useState<Alert[] | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [connected, setConnected] = useState(false)

  useEffect(() => {
    async function load() {
      const response = await fetch('/api/v1/alerts?status=ACTIVE,ACKNOWLEDGED')
      if (!response.ok) {
        throw new Error(`HTTP ${response.status}`)
      }
      const data = await response.json()
      setAlerts(data)
    }
    load().catch((e) => setError(String(e)))
  }, [])

  useEffect(() => {
    const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws'
    const client = new Client({
      brokerURL: `${protocol}://${window.location.host}/ws`,
      reconnectDelay: 5000,
      onConnect: () => {
        setConnected(true)
        
        client.subscribe('/topic/alerts', (message) => {
          const event = JSON.parse(message.body)
          console.log(`alert event`, event)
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

  // Early return
  if (error) return <p>Error: {error}</p>
  if (alerts === null) return <p>Loading...</p>

  return (
  <>
    <h1>Active Alerts Count: {alerts.length}</h1>
    <p>WebSocket: {connected ? "connected" : "disconnected"}</p>
  </>
  )
}



export default App
