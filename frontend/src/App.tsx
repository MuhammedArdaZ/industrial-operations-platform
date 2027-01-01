import { useEffect, useRef, useState } from 'react'
import { AlertList } from './AlertList'
import { errorMessage, initialFeedState, startLiveFeed } from './liveFeed'
import type { LiveFeed } from './liveFeed'
import { MachineGrid } from './MachineGrid'

function App() {
  const [state, setState] = useState(initialFeedState)
  const [actionError, setActionError] = useState<string | null>(null)
  const [now, setNow] = useState(() => Date.now())
  const feed = useRef<LiveFeed | null>(null)

  useEffect(() => {
    const liveFeed = startLiveFeed(setState)
    feed.current = liveFeed
    return () => liveFeed.stop()
  }, [])

  // Re-renders the "12 s ago" texts; without it a silent machine would look fresh forever.
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 1000)
    return () => clearInterval(timer)
  }, [])

  async function acknowledge(alertId: string) {
    setActionError(null)
    try {
      await feed.current?.acknowledge(alertId)
    } catch (e) {
      setActionError(`Could not acknowledge the alert: ${errorMessage(e)}`)
    }
  }

  const { connected, error, alerts, machines, machineNames } = state

  return (
    <main>
      <header>
        <h1>Factory floor</h1>
        <p className={connected ? 'connection' : 'connection offline'} role="status">
          {connected ? 'Live' : 'Disconnected'}
        </p>
      </header>

      {!connected && alerts !== null && (
        <p className="notice" role="alert">
          Connection lost. The values below may be out of date. Reconnecting…
        </p>
      )}
      {error && (
        <p className="notice" role="alert">
          {error}. Retrying…
        </p>
      )}
      {actionError && (
        <p className="notice" role="alert">
          {actionError} <button onClick={() => setActionError(null)}>Dismiss</button>
        </p>
      )}

      {alerts === null || machines === null ? (
        <p>Loading…</p>
      ) : (
        <>
          <AlertList alerts={alerts} machineNames={machineNames} onAcknowledge={acknowledge} />
          <MachineGrid machines={machines} alerts={alerts} machineNames={machineNames} now={now} />
        </>
      )}
    </main>
  )
}

export default App
