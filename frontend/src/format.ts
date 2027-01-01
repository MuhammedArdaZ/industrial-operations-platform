const RULES: Record<string, { label: string; format: (value: number) => string }> = {
  HIGH_TEMPERATURE: { label: 'High temperature', format: formatTemperature },
  HIGH_VIBRATION: { label: 'High vibration', format: formatVibration },
}

export function formatTemperature(value: number): string {
  return `${value.toFixed(1)} °C`
}

export function formatVibration(value: number): string {
  return `${value.toFixed(3)} g`
}

// An unknown rule type is still shown, with its raw name and value.
export function describeRule(ruleType: string) {
  return RULES[ruleType] ?? { label: ruleType, format: String }
}

export function formatTime(timestamp: string): string {
  return new Date(timestamp).toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'medium' })
}

export function formatAge(milliseconds: number): string {
  const seconds = Math.max(0, Math.floor(milliseconds / 1000))
  if (seconds < 60) return `${seconds} s ago`
  if (seconds < 3600) return `${Math.floor(seconds / 60)} min ago`
  if (seconds < 86_400) return `${Math.floor(seconds / 3600)} h ago`
  return `${Math.floor(seconds / 86_400)} d ago`
}
