import { useState } from 'react'
import type { Alert } from './api'
import { describeRule, formatTime } from './format'

type Props = {
  alerts: Alert[]
  machineNames: Record<string, string>
  onAcknowledge: (alertId: string) => Promise<void>
}

// ACTIVE alerts first, newest first within each group.
function byUrgency(a: Alert, b: Alert): number {
  if (a.status !== b.status) {
    return a.status === 'ACTIVE' ? -1 : 1
  }
  return b.triggeredAt.localeCompare(a.triggeredAt) || a.id.localeCompare(b.id)
}

export function AlertList({ alerts, machineNames, onAcknowledge }: Props) {
  const active = alerts.filter((a) => a.status === 'ACTIVE').length

  return (
    <section aria-labelledby="alerts-heading">
      <h2 id="alerts-heading">
        Open alerts{' '}
        <small>
          {active} active, {alerts.length - active} acknowledged
        </small>
      </h2>
      {alerts.length === 0 ? (
        <p className="empty">No open alerts.</p>
      ) : (
        <ul className="alerts">
          {alerts.toSorted(byUrgency).map((alert) => (
            <AlertRow
              key={alert.id}
              alert={alert}
              machineName={machineNames[alert.machineId] ?? alert.sensorId}
              onAcknowledge={onAcknowledge}
            />
          ))}
        </ul>
      )}
    </section>
  )
}

type RowProps = { alert: Alert; machineName: string; onAcknowledge: Props['onAcknowledge'] }

function AlertRow({ alert, machineName, onAcknowledge }: RowProps) {
  const [sending, setSending] = useState(false)
  const rule = describeRule(alert.ruleType)
  const isActive = alert.status === 'ACTIVE'

  async function handleClick() {
    setSending(true)
    await onAcknowledge(alert.id)
    setSending(false)
  }

  return (
    <li className={isActive ? 'alert active' : 'alert'}>
      <div>
        <strong>
          {isActive && <span aria-hidden="true">▲ </span>}
          {rule.label}
        </strong>
        <p>
          {machineName} · since {formatTime(alert.triggeredAt)}
        </p>
      </div>
      <div className="reading">
        <strong>{rule.format(alert.currentValue)}</strong>
        <p>limit {rule.format(alert.thresholdValue)}</p>
      </div>
      {isActive ? (
        <button onClick={handleClick} disabled={sending}>
          {sending ? 'Sending…' : 'Acknowledge'}
        </button>
      ) : (
        <p className="acknowledged">
          ✓ Acknowledged
          {alert.acknowledgedAt && <> {formatTime(alert.acknowledgedAt)}</>}
        </p>
      )}
    </li>
  )
}
