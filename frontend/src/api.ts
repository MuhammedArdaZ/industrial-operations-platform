// REST client. Relative URLs on purpose: the page and the API share one origin (see vite.config.ts).

const REQUEST_TIMEOUT_MS = 10_000

export type Alert = {
  id: string
  machineId: string
  sensorId: string
  ruleType: string
  status: 'ACTIVE' | 'ACKNOWLEDGED' | 'RESOLVED'
  currentValue: number
  thresholdValue: number
  triggeredAt: string
  acknowledgedAt: string | null
  version: number
}

export type MachineState = {
  machineId: string
  sensorId: string
  receivedAt: string
  temperature: number
  vibration: number
  version: number
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`/api/v1${path}`, { ...init, signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS) })
  if (!response.ok) {
    // Spring sends a ProblemDetail body for handled errors; the proxy's 502 has no JSON body.
    const problem = await response.json().catch(() => null)
    throw new Error(problem?.detail ?? `HTTP ${response.status}`)
  }
  return response.json()
}

export const fetchOpenAlerts = () => request<Alert[]>('/alerts?status=ACTIVE,ACKNOWLEDGED')

export const fetchMachineStates = () => request<MachineState[]>('/machine-states')

export const fetchMachineName = (machineId: string) =>
  request<{ name: string }>(`/machines/${machineId}`).then((machine) => machine.name)

export const acknowledgeAlert = (alertId: string) =>
  request<Alert>(`/alerts/${alertId}/acknowledge`, { method: 'POST' })
