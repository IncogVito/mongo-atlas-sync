import { ChangeStream, ChangeStreamDocument, Db, MongoClient, MongoServerError, ResumeToken, Timestamp } from 'mongodb'
import { applyBatch } from './applyChange'
import { config } from './config'
import { bootstrapFromRemote, isEmpty, pushLocalToRemote } from './fullCopy'
import { createLogger } from './logger'

const log = createLogger('Sync')

const STATE_ID = 'changeStream'
const MAX_RETRY_DELAY_MS = 60_000

/** Error codes meaning "the resume point is gone from the oplog". */
const HISTORY_LOST_CODES = new Set([286 /* ChangeStreamHistoryLost */, 280 /* ChangeStreamFatalError */])

interface SyncState {
  _id: string
  /** Resume token of the last event applied to the remote. */
  token?: ResumeToken
  /** Cluster time to start from when there is no token yet (after a full copy). */
  startAt?: Timestamp
  updatedAt: Date
}

export class Sync {
  private stream?: ChangeStream
  private stopping = false
  private applied = 0
  private lastEventAt?: Date

  constructor(private readonly localClient: MongoClient, private readonly remoteClient: MongoClient) {}

  private get local(): Db { return this.localClient.db(config.dbName) }
  private get remote(): Db { return this.remoteClient.db(config.dbName) }
  private get state() { return this.local.collection<SyncState>(config.stateCollection) }

  async run(): Promise<void> {
    setInterval(() => this.logStatus(), config.statusIntervalMs).unref()

    while (!this.stopping) {
      try {
        const state = await this.state.findOne({ _id: STATE_ID })
        if (!state?.token && !state?.startAt) await this.initialCopy()
        await this.streamChanges()
      } catch (err) {
        if (this.stopping) break
        if (err instanceof MongoServerError && HISTORY_LOST_CODES.has(Number(err.code))) {
          log.warn(`Resume point lost (code ${err.code}) — forgetting token, full reconcile follows`)
          await this.state.deleteOne({ _id: STATE_ID })
          continue
        }
        log.error('Sync loop failed, restarting in 5s', err)
        await sleep(5_000)
      }
    }
  }

  async stop(): Promise<void> {
    this.stopping = true
    await this.stream?.close().catch(() => {})
  }

  /** No usable resume point: bring both sides in line, then remember where to start streaming. */
  private async initialCopy(): Promise<void> {
    let startAt: Timestamp

    if (await isEmpty(this.local)) {
      log.info('Local database is empty → bootstrap from remote')
      await bootstrapFromRemote(this.local, this.remote)
      // Captured AFTER the copy: the copy's own inserts must not be replayed to the remote.
      // (Nobody else writes to an empty, not-yet-used local database.)
      startAt = await this.currentClusterTime()
    } else {
      log.info('Local database has data but no resume point → local wins, reconcile remote')
      // Captured BEFORE the reconcile, so no local write made meanwhile is missed.
      startAt = await this.currentClusterTime()
      await pushLocalToRemote(this.local, this.remote)
    }

    await this.saveState({ startAt })
    log.info('Initial copy done')
  }

  private async streamChanges(): Promise<void> {
    const state = await this.state.findOne({ _id: STATE_ID })
    const resume = state?.token
      ? { resumeAfter: state.token }
      : { startAtOperationTime: state!.startAt }

    this.stream = this.local.watch(
      [{ $match: { 'ns.coll': { $ne: config.stateCollection } } }],
      { ...resume, fullDocument: 'updateLookup', showExpandedEvents: true },
    )
    log.info(state?.token ? 'Change stream resumed from saved token' : 'Change stream started from initial copy point')

    // Events are drained in batches: whatever is already waiting (up to BATCH_SIZE) goes to the
    // remote as one ordered bulk write, so a burst of N local writes costs ~1 round trip, not N.
    while (await this.stream.hasNext()) {
      const batch: ChangeStreamDocument[] = [await this.stream.next()]
      while (batch.length < config.batchSize && batch.at(-1)!.operationType !== 'invalidate') {
        const more = await this.stream.tryNext()
        if (!more) break
        batch.push(more)
      }

      await this.applyWithRetry(batch)
      await this.saveState({ token: batch.at(-1)!._id })
      this.applied += batch.length
      this.lastEventAt = new Date()
      if (batch.length > 1) log.debug(`Applied batch of ${batch.length} events`)

      if (batch.at(-1)!.operationType === 'invalidate') {
        log.warn('Change stream invalidated — restarting')
        await this.state.deleteOne({ _id: STATE_ID })
        return
      }
    }
  }

  /** Retries forever (with backoff): events must never be skipped, or the copies diverge. */
  private async applyWithRetry(batch: ChangeStreamDocument[]): Promise<void> {
    for (let attempt = 1; ; attempt++) {
      try {
        await applyBatch(batch, this.remote)
        if (attempt > 1) log.info(`Applied ${batch.length} event(s) after ${attempt} attempts`)
        return
      } catch (err) {
        if (this.stopping) throw err
        const delay = Math.min(1_000 * 2 ** (attempt - 1), MAX_RETRY_DELAY_MS)
        log.error(`Applying ${batch.length} event(s) to remote failed (attempt ${attempt}), retrying in ${delay}ms`, err)
        await sleep(delay)
      }
    }
  }

  private async saveState(patch: Partial<SyncState>): Promise<void> {
    await this.state.updateOne(
      { _id: STATE_ID },
      { $set: { ...patch, updatedAt: new Date() } },
      { upsert: true },
    )
  }

  private async currentClusterTime(): Promise<Timestamp> {
    const res = await this.localClient.db('admin').command({ ping: 1 })
    const time = res.$clusterTime?.clusterTime ?? res.operationTime
    if (!time) throw new Error('Local MongoDB returned no cluster time — is it a replica set?')
    return time as Timestamp
  }

  private logStatus(): void {
    log.info(`status: applied=${this.applied} lastEvent=${this.lastEventAt?.toISOString() ?? 'none'}`)
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}
