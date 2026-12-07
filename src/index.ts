import { MongoClient } from 'mongodb'
import { config } from './config'
import { createLogger } from './logger'
import { Sync } from './sync'

const log = createLogger('Main')

function redact(uri: string): string {
  return uri.replace(/\/\/[^@/]*@/, '//***@').replace(/\?.*$/, '')
}

async function main(): Promise<void> {
  log.info(`mongo-atlas-sync: db=${config.dbName}`)
  log.info(`  local  (primary): ${redact(config.localUri)}`)
  log.info(`  remote (replica): ${redact(config.remoteUri)}`)

  const local = new MongoClient(config.localUri, { serverSelectionTimeoutMS: 15_000 })
  const remote = new MongoClient(config.remoteUri, { serverSelectionTimeoutMS: 15_000, retryWrites: true })
  await local.connect()
  await remote.connect()
  log.info('Connected to both databases')

  const sync = new Sync(local, remote)

  let shuttingDown = false
  const shutdown = async (signal: string) => {
    if (shuttingDown) return
    shuttingDown = true
    log.info(`${signal} received — stopping (resume token is saved after every event)`)
    await sync.stop()
    await Promise.allSettled([local.close(), remote.close()])
    process.exit(0)
  }
  process.on('SIGTERM', () => void shutdown('SIGTERM'))
  process.on('SIGINT', () => void shutdown('SIGINT'))

  await sync.run()
}

main().catch(err => {
  log.error('Fatal error', err)
  process.exit(1)
})
