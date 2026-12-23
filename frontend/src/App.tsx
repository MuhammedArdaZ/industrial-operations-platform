import { useEffect, useState } from 'react'

type Alert = { id: string; status: string }

function App() {
  const [alerts, setAlerts] = useState<Alert[] | null>(null)
  const [error, setError] = useState<string | null>(null)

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

  // Early return
  if (error) return <p>Error: {error}</p>
  if (alerts === null) return <p>Loading...</p>
  return <h1>Active Alerts Count: {alerts.length}</h1>
}

export default App
