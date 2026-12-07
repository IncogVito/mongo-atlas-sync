import { readFileSync } from 'node:fs'

/** Reads NAME, or the contents of the file at NAME_FILE (k8s / docker secrets). */
function read(name: string): string | undefined {
  const file = process.env[`${name}_FILE`]
  if (file) return readFileSync(file, 'utf8').trim()
  const value = process.env[name]
  return value === undefined || value === '' ? undefined : value.trim()
}

function required(name: string): string {
  const value = read(name)
  if (!value) throw new Error(`Missing required setting: ${name} (or ${name}_FILE)`)
  return value
}

function int(name: string, fallback: number): number {
  const raw = read(name)
  if (!raw) return fallback
  const parsed = Number.parseInt(raw, 10)
  if (Number.isNaN(parsed) || parsed <= 0) throw new Error(`${name} must be a positive integer, got "${raw}"`)
  return parsed
}

export const config = {
  /** Local MongoDB (primary, must be a replica set member — change streams). */
  localUri: required('LOCAL_URI'),
  /** Remote MongoDB, e.g. Atlas (replica, receives every change). */
  remoteUri: required('REMOTE_URI'),
  /** Database synced on both sides. */
  dbName: required('DB_NAME'),
  /** Collection in the LOCAL database holding the resume token. Never synced. */
  stateCollection: read('STATE_COLLECTION') ?? '_atlas_sync_state',
  /** Documents per bulk write during full copies. */
  batchSize: int('BATCH_SIZE', 500),
  /** How often a status line is logged. */
  statusIntervalMs: int('STATUS_INTERVAL_MS', 300_000),
} as const
