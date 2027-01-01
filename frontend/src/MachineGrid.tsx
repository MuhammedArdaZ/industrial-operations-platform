import type { Alert, MachineState } from './api'
import { formatAge, formatTemperature, formatVibration } from './format'

const SILENT_AFTER_MS = 60_000

type Props = {
  machines: MachineState[]
  alerts: Alert[]
  machineNames: Record<string, string>
  now: number
}

export function MachineGrid({ machines, alerts, machineNames, now }: Props) {
  const nameOf = (machine: MachineState) => machineNames[machine.machineId] ?? machine.sensorId
  const ageOf = (machine: MachineState) => now - Date.parse(machine.receivedAt)

  const sorted = machines.toSorted(
    (a, b) => nameOf(a).localeCompare(nameOf(b)) || a.machineId.localeCompare(b.machineId),
  )
  const reporting = sorted.filter((m) => ageOf(m) < SILENT_AFTER_MS)
  const silent = sorted.filter((m) => ageOf(m) >= SILENT_AFTER_MS)

  return (
    <section aria-labelledby="machines-heading">
      <h2 id="machines-heading">
        Machines{' '}
        <small>
          {reporting.length} reporting, {silent.length} silent
        </small>
      </h2>
      {machines.length === 0 && <p className="empty">No machine has sent data yet.</p>}
      <ul className="machines">
        {[...reporting, ...silent].map((machine) => {
          const openAlerts = alerts.filter((a) => a.machineId === machine.machineId).length
          return (
            <li key={machine.machineId} className={ageOf(machine) < SILENT_AFTER_MS ? 'machine' : 'machine silent'}>
              <h3>{nameOf(machine)}</h3>
              <dl>
                <div>
                  <dt>Temperature</dt>
                  <dd>{formatTemperature(machine.temperature)}</dd>
                </div>
                <div>
                  <dt>Vibration</dt>
                  <dd>{formatVibration(machine.vibration)}</dd>
                </div>
              </dl>
              <p>
                {ageOf(machine) < SILENT_AFTER_MS ? 'Updated' : 'Silent, last reading'} {formatAge(ageOf(machine))}
                {openAlerts > 0 && (
                  <span className="machine-alerts">
                    {' '}
                    ▲ {openAlerts} open {openAlerts === 1 ? 'alert' : 'alerts'}
                  </span>
                )}
              </p>
            </li>
          )
        })}
      </ul>
    </section>
  )
}
