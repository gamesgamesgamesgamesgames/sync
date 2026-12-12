/**
 * Generic incremental sync for all entity types.
 *
 * Uses IGDB's `updated_at` field to fetch only entities that have
 * changed since the last sync. New entities are batch-created,
 * existing entities are updated via putRecord.
 */

import type { IGDBClient } from '../igdb/client.js'
import type { AtprotoClient } from '../atproto/client.js'
import type { StateManager, EntityType } from '../state.js'
import { XRPCError } from '@atproto/xrpc'
import { ContributionRequestError, RecordReadError, type ContributionClient } from '../contributions/client.js'
import { PdsResolutionError } from '../atproto/pds-resolver.js'
import { RecordUnreadableError, syncGameViaContribution, type ContributionSyncResult, type SyncGameOptions } from '../contributions/handler.js'
import { errorLabel, prefetch } from '../helpers.js'
import { flushBatch, type PendingRecord } from './batch.js'
import { ConcurrencyPool } from '../concurrency.js'
import type { BudgetStop, RunBudget } from '../budget.js'

export interface SyncEntityConfig<T extends { id: number }> {
	entityType: EntityType
	igdbEndpoint: string
	igdbFields: string
	collection: string
	mapRecord: (item: T) => Promise<Record<string, unknown>>
	/** How to derive the state key from the IGDB item (default: String(item.id)) */
	getStateKey?: (item: T) => string
	/** Update batch size — default 200, use 10 for games (large records hit 2MB limit) */
	updateBatchSize?: number
	/** Number of concurrent mapRecord calls per page — default 1 (sequential) */
	concurrency?: number
	/** IGDB pagination offset to start from — skips ahead in the full scan */
	startOffset?: number
	/**
	 * Sync exactly these IGDB ids, in pages of IGDB_IDS_PAGE_SIZE, instead of
	 * what changed since the cursor. Every id is mapped, even ones already in
	 * state. The run never writes the cursor or the breaker count, and
	 * doesn't charge failed runs to streaks. Successes and permanent
	 * failures still clear a game's streak, and permanent failures still go
	 * to `failures`, as in a nightly run. startOffset is ignored.
	 */
	igdbIds?: number[]
	/**
	 * With igdbIds: this is the end-of-run pass over the retry queue. Unlike
	 * a one-off targeted run, its failures are charged to their entities'
	 * streaks (once per run), so an entity that keeps failing is given up.
	 */
	retryQueued?: boolean
	/**
	 * The IGDB id behind a state key, for retrying it by id; undefined when the
	 * key belongs to another config sharing this entity type (collections and
	 * franchises both use `collection`). Default: the key itself, if numeric.
	 */
	retryIdOf?: (key: string) => number | undefined
	/** Return the slug for this item, if any. When set, the slug is written via HappyView's putGame XRPC. */
	getSlug?: (item: T) => string | undefined
	/** HappyView base URL for XRPC calls (e.g. slug writes via putGame). Required when getSlug is set. */
	happyviewUrl?: string
	/** HappyView API key for authenticating XRPC calls. */
	happyviewApiKey?: string
	/** When set, games are synced via the contribution path instead of direct writes. */
	contributionClient?: ContributionClient
	/** Told which images' blobs the contributor's PDS turned out to lack. */
	onMissingContributorBlobs?: (imageIds: string[]) => void
	/** Whether an IGDB image's blob, at this CID, is mirrored to the catalogue repo; part of correction rkeys. */
	isImageMirrored?: (imageId: string, cid: string) => boolean
	/** Copy refused media blobs to the contributor's repo again, so the media can be retried in the same run. */
	restoreContributorBlobs?: SyncGameOptions['restoreContributorBlobs']
	/** Told which blobs a created contribution references. */
	onContributorBlobsReferenced?: SyncGameOptions['onContributorBlobsReferenced']
	/** Told how each entity's contribution went (created, skipped or held). */
	onContributionResult?: (key: string, action: ContributionSyncResult['action']) => void
	/** Consecutive failed runs before a queued entity is given up and moved to `failures` (default SYNC_MAX_FAILED_RUNS or 3). */
	maxFailedRuns?: number
	/** Warn when the cursor is older than this many hours (default SYNC_CURSOR_ALERT_HOURS or 72). */
	cursorAlertHours?: number
	/** Per-entity failures as a share of write attempts above which the run counts as systemic (default SYNC_ENTITY_FAILURE_RATIO or 0.2). */
	entityFailureRatio?: number
	/** The breaker never trips on fewer per-entity failures than this (default SYNC_BREAKER_MIN_FAILURES or 5). */
	breakerMinFailures?: number
	/** The breaker trips when this many per-entity failures share one error (default SYNC_BREAKER_SAME_ERROR or 10). */
	breakerSameError?: number
	/** ...and they're more than this share of write attempts (default SYNC_BREAKER_SAME_ERROR_RATIO or 0.05). */
	breakerSameErrorRatio?: number
	/** Consecutive pages the breaker trips on before the walk stops (default SYNC_BREAKER_STOP_PAGES or 3). */
	breakerStopPages?: number
	/** Consecutive tripped runs after which failures are charged again (default SYNC_BREAKER_MAX_TRIPS or 3). */
	maxBreakerTrips?: number
	/** Checked before each batch; the pass stops cleanly once it's spent. */
	budget?: RunBudget
	/** Another config reads and writes this entity type's cursor, so this one never checkpoints it mid-run. */
	sharesCursor?: boolean
}

export interface SyncResult {
	created: number
	updated: number
	skipped: number
	failed: number
	/** Failures a rerun might fix: queued for retry, or holding the cursor in a systemic run. */
	retryable: number
	/** Entities this run charged to the retry queue (and didn't give up). */
	queued: number
	/** Entities moved to `failures` this run after too many failed runs. */
	givenUp: number
	/** Whether the incremental-sync cursor moved forward. */
	cursorAdvanced: boolean
	/** Failures that hit everything alike (auth, rate limits, outages), plus a tripped circuit breaker. */
	systemic: number
	/** The cursor-age alert fired at the start of this run. */
	cursorAlert: boolean
	/** Why the run stopped early, if it did. */
	aborted?: string
	/** The run budget ran out before the pass finished. */
	stopped?: BudgetStop
}

/** True when a run needs a human: exit non-zero so systemd OnFailure alerts. */
export function needsAttention(result: SyncResult): boolean {
	return result.cursorAlert || result.systemic > 0 || result.givenUp > 0 || !!result.aborted
}

/**
 * What kind of failure an entity had. Retryable failures (`systemic` and
 * `entity`) go to the retry queue and the cursor moves on, unless the run as
 * a whole looks systemic; see syncEntityType.
 *
 * - `permanent`: HappyView refused the request itself (a 4xx other than
 *   auth, timeout or rate limit). Recorded in `failures`, never retried.
 * - `systemic`: auth, rate limits, gateway errors (502/503/504), network
 *   errors and timeouts, including those reading a game's stored record.
 *   When enough of a run's failures are like this (the breaker limits
 *   below), it's an outage: the cursor holds and no entity is charged. A
 *   few of them are queued like any other retryable failure.
 * - `entity`: anything else, including a plain 500 (HappyView 2.17.5 answers
 *   every Lua error() with 500, so a script refusing one game looks like
 *   this) and errors from our own code. Queued; after SYNC_MAX_FAILED_RUNS
 *   consecutive failed runs the entity moves to `failures` and the run
 *   alerts. If the circuit breaker trips on them (a bad deploy, say), the
 *   cursor holds and no new streak starts.
 */
export type FailureKind = 'permanent' | 'systemic' | 'entity'

const SYSTEMIC_STATUSES = [401, 403, 408, 429, 502, 503, 504]

export function classifyFailure(err: unknown): FailureKind {
	// Reading a game's stored record: only transport trouble (network,
	// timeouts, 5xx or 429 after retries, a PDS that can't be reached) is
	// systemic. A record the PDS says isn't there, a 4xx, or a DID that won't
	// resolve (404, 410, tombstone, no PDS service) is that game's problem, so
	// one bad record can't pin the cursor. A whole-path outage like
	// 2026-11-15's still trips the breaker through its ratio and same-error
	// rules.
	if (err instanceof RecordUnreadableError) return 'entity'
	if (err instanceof RecordReadError) {
		return err.status >= 500 || err.status === 429 ? 'systemic' : 'entity'
	}
	if (err instanceof PdsResolutionError) {
		return err.transient ? 'systemic' : 'entity'
	}
	if (err instanceof Error && (err.name === 'TimeoutError' || err.name === 'AbortError')) {
		return 'systemic'
	}
	if (err instanceof ContributionRequestError || err instanceof XRPCError) {
		const status = err.status
		if (SYSTEMIC_STATUSES.includes(status)) return 'systemic'
		if (status >= 400 && status < 500) return 'permanent'
		return 'entity'
	}
	// fetch() reports connection failures as a TypeError("fetch failed").
	if (err instanceof TypeError && /fetch failed|ECONNRESET|ETIMEDOUT|ENOTFOUND|socket/i.test(err.message)) {
		return 'systemic'
	}
	return 'entity'
}

/** Kept for callers that only need the yes/no answer. */
export function isPermanentFailure(err: unknown): boolean {
	return classifyFailure(err) === 'permanent'
}

/** A retryable failure of one entity, waiting to be charged to the retry queue. */
interface QueuedFailure {
	key: string
	message: string
	kind: FailureKind
}

/** A mapRecord failure, carrying the key of the entity it was mapping. */
class KeyedFailure extends Error {
	constructor(readonly key: string, readonly cause: unknown) {
		super((cause as Error)?.message ?? String(cause))
	}
}

/** Raised to stop a run that cannot succeed (the sync account's auth is refused). */
class StopRun extends Error {}

/** createContribution refusing the sync account's auth means every game will fail the same way. */
function isAuthRefusal(err: unknown): boolean {
	return err instanceof ContributionRequestError
		&& err.operation === 'createContribution'
		&& (err.status === 401 || err.status === 403)
}

/** Wraps a contribution client so each createContribution call is counted. */
function countingClient(client: ContributionClient, onCreate: () => void): ContributionClient {
	const counted = Object.create(client) as ContributionClient
	counted.createContribution = (params) => {
		onCreate()
		return client.createContribution(params)
	}
	return counted
}

/**
 * The shape of an error message with names, ids, URIs and numbers taken out,
 * so failures from one cause group together.
 */
export function errorShape(message: string): string {
	return message
		.replace(/at:\/\/\S+/g, '<uri>')
		.replace(/did:[a-z]+:[\w.:%-]+/g, '<did>')
		.replace(/"[^"]*"|'[^']*'/g, '<str>')
		.replace(/\d+/g, 'N')
		.replace(/\s+/g, ' ')
		.trim()
		.toLowerCase()
}

export interface BreakerLimits {
	ratio: number
	minFailures: number
	sameError: number
	/** Failures sharing one error must also be more than this share of write attempts. */
	sameErrorRatio: number
}

/**
 * Whether a run's per-entity failures look like one systemic cause rather
 * than individual bad entities. Returns why it tripped, or null.
 *
 * - Too many relative to writes attempted. Most games are skipped before they
 *   write anything, so dividing by every game seen would hide a bad deploy.
 * - Too many sharing one error, at a lower ratio. HappyView 2.17.5 answers
 *   every Lua error() with the same 500 shape, so a script broken by a deploy
 *   shows up as one message repeated. The ratio keeps a few hundred PDS
 *   hiccups in a 10k-write run from counting as one cause.
 *
 * Neither trips on fewer than `minFailures`, so one bad game on a quiet night
 * is still counted against that game.
 */
export function breakerTrips(messages: string[], writeAttempts: number, limits: BreakerLimits): string | null {
	if (messages.length < limits.minFailures) return null
	const ratio = messages.length / Math.max(writeAttempts, 1)
	if (ratio > limits.ratio) {
		return `${messages.length} per-entity failures against ${writeAttempts} write attempts (${Math.round(ratio * 100)}% > ${Math.round(limits.ratio * 100)}%)`
	}
	const shapes = new Map<string, number>()
	for (const m of messages) {
		const shape = errorShape(m)
		shapes.set(shape, (shapes.get(shape) ?? 0) + 1)
	}
	for (const [shape, n] of shapes) {
		if (n >= limits.sameError && n / Math.max(writeAttempts, 1) > limits.sameErrorRatio) {
			return `${n} per-entity failures share one error: ${shape.slice(0, 160)}`
		}
	}
	return null
}

function envNumber(name: string, fallback: number): number {
	const value = Number(process.env[name])
	return Number.isFinite(value) && value > 0 ? value : fallback
}

/** Like envNumber, but 0 is a valid setting (it turns the ratio off). */
function envRatio(name: string, fallback: number): number {
	const raw = process.env[name]
	const value = Number(raw)
	return raw !== undefined && raw !== '' && Number.isFinite(value) && value >= 0 ? value : fallback
}

/** Deep-compare two records, ignoring the `$type` field added by the PDS. */
function recordsEqual(
	existing: Record<string, unknown>,
	incoming: Record<string, unknown>,
	collection: string,
): boolean {
	// Normalize: add $type to incoming so both sides match
	const normalized = { $type: collection, ...incoming }
	return JSON.stringify(sortKeys(existing)) === JSON.stringify(sortKeys(normalized))
}

function sortKeys(obj: unknown): unknown {
	if (obj === null || typeof obj !== 'object') return obj
	if (Array.isArray(obj)) return obj.map(sortKeys)
	const sorted: Record<string, unknown> = {}
	for (const key of Object.keys(obj as Record<string, unknown>).sort()) {
		sorted[key] = sortKeys((obj as Record<string, unknown>)[key])
	}
	return sorted
}

async function putSlugViaXrpc(happyviewUrl: string, apiKey: string, uri: string, slug: string): Promise<void> {
	const response = await fetch(`${happyviewUrl}/xrpc/games.gamesgamesgamesgames.putGame`, {
		method: 'POST',
		headers: {
			'Content-Type': 'application/json',
			'Authorization': `Bearer ${apiKey}`,
		},
		body: JSON.stringify({ uri, slug }),
	})
	if (!response.ok) {
		const body = await response.text()
		throw new Error(`putGame returned ${response.status}: ${body}`)
	}
}

/** Ids per `where id = (…)` clause; also IGDB's page size, so each clause is one request. */
export const IGDB_IDS_PAGE_SIZE = 500

/** One IGDB `where` clause per page of IGDB_IDS_PAGE_SIZE ids. */
export function igdbIdWhereClauses(ids: number[]): string[] {
	const clauses: string[] = []
	for (let i = 0; i < ids.length; i += IGDB_IDS_PAGE_SIZE) {
		clauses.push(`where id = (${ids.slice(i, i + IGDB_IDS_PAGE_SIZE).join(',')});`)
	}
	return clauses
}

export async function syncEntityType<T extends { id: number }>(
	config: SyncEntityConfig<T>,
	igdb: IGDBClient,
	atproto: AtprotoClient,
	state: StateManager,
): Promise<SyncResult> {
	const { entityType, igdbEndpoint, igdbFields, collection } = config
	const getKey = config.getStateKey ?? ((item: T) => String(item.id))
	const updateBatchSize = config.updateBatchSize ?? 200
	const concurrency = config.concurrency ?? 1
	const targeted = config.igdbIds !== undefined
	const startOffset = targeted ? 0 : config.startOffset ?? 0

	const syncStartedAt = Math.floor(Date.now() / 1000)
	const lastSyncAt = state.getLastSyncAt(entityType)
	// Whether to map entities already in state, rather than skip them as a full scan does.
	const remap = targeted || !!lastSyncAt

	let where = ''
	if (targeted) {
		console.log(`[sync] ${entityType}: targeted sync of ${config.igdbIds!.length} IGDB id(s); the cursor is left alone`)
	} else if (lastSyncAt) {
		where = `where updated_at > ${lastSyncAt};`
		console.log(`[sync] ${entityType}: incremental sync (changes since ${new Date(lastSyncAt * 1000).toISOString()})`)
	} else {
		console.log(`[sync] ${entityType}: full scan (no previous sync timestamp)`)
	}

	const result: SyncResult = { created: 0, updated: 0, skipped: 0, failed: 0, retryable: 0, queued: 0, givenUp: 0, cursorAdvanced: false, systemic: 0, cursorAlert: false }
	const maxFailedRuns = config.maxFailedRuns ?? envNumber('SYNC_MAX_FAILED_RUNS', 3)
	const cursorAlertHours = config.cursorAlertHours ?? envNumber('SYNC_CURSOR_ALERT_HOURS', 72)
	const entityFailureRatio = config.entityFailureRatio ?? envNumber('SYNC_ENTITY_FAILURE_RATIO', 0.2)
	const entityFailures: QueuedFailure[] = []
	const systemicFailures: QueuedFailure[] = []
	// Retryable failures with no entity key to queue them under.
	let unkeyedFailures = 0
	const sinceCheckpoint: QueuedFailure[] = []
	let checkpointing = !targeted && !!lastSyncAt && !config.sharesCursor
	const retryKeys: string[] = []
	/** An entity succeeded (or was skipped as unchanged): it leaves the retry queue. */
	const succeeded = (key: string) => state.clearFailureStreak(entityType, key)
	const breakerMinFailures = config.breakerMinFailures ?? envNumber('SYNC_BREAKER_MIN_FAILURES', 5)
	const breakerSameError = config.breakerSameError ?? envNumber('SYNC_BREAKER_SAME_ERROR', 10)
	const breakerSameErrorRatio = config.breakerSameErrorRatio ?? envRatio('SYNC_BREAKER_SAME_ERROR_RATIO', 0.05)
	const breakerStopPages = config.breakerStopPages ?? envNumber('SYNC_BREAKER_STOP_PAGES', 3)
	const maxBreakerTrips = config.maxBreakerTrips ?? envNumber('SYNC_BREAKER_MAX_TRIPS', 3)
	// Writes this run attempted: createContribution calls on the contribution
	// path, record writes on the direct path. Most games are skipped before
	// they write anything, so this, not every game seen, is the breaker's
	// denominator.
	let writeAttempts = 0
	const contributionClient = config.contributionClient && countingClient(config.contributionClient, () => { writeAttempts++ })

	const cursorAgeHours = lastSyncAt && !targeted ? (syncStartedAt - lastSyncAt) / 3600 : 0

	/**
	 * Record a failure. Retryable failures are charged to their entity's
	 * streak (the retry queue) only at the end of the run, once the circuit
	 * breakers have decided whether the run as a whole was systemic.
	 */
	const recordFailure = (key: string | undefined, err: unknown) => {
		result.failed++
		const kind = classifyFailure(err)
		if (kind === 'permanent') {
			if (key) {
				state.addFailure(entityType, key)
				// A stale streak would make a later failure of this game during a
				// breaker trip count as "already failing".
				state.clearFailureStreak(entityType, key)
			}
			return
		}
		result.retryable++
		if (key) {
			retryKeys.push(key)
			const failure = { key, message: (err as Error)?.message ?? String(err), kind }
			if (kind === 'systemic') systemicFailures.push(failure)
			else entityFailures.push(failure)
			sinceCheckpoint.push(failure)
		} else {
			// Nothing to queue it under, so only holding the cursor keeps it.
			unkeyedFailures++
		}
		if (isAuthRefusal(err)) {
			throw new StopRun(`createContribution refused the sync account (${(err as ContributionRequestError).status}); stopping instead of failing every game the same way`)
		}
	}

	const pool = new ConcurrencyPool(concurrency)
	let totalProcessed = 0

	if (startOffset > 0) {
		console.log(`[sync] ${entityType}: starting at offset ${startOffset}`)
	}

	const wheres = targeted ? igdbIdWhereClauses(config.igdbIds!) : [where]
	async function* pages(): AsyncGenerator<{ items: T[]; offset: number; checkpoint?: number }> {
		if (lastSyncAt && !targeted) {
			yield* igdb.changedSince<T>(igdbEndpoint, igdbFields, lastSyncAt!)
			return
		}
		for (const w of wheres) yield* igdb.paginate<T>(igdbEndpoint, igdbFields, startOffset, w)
	}

	const limits: BreakerLimits = { ratio: entityFailureRatio, minFailures: breakerMinFailures, sameError: breakerSameError, sameErrorRatio: breakerSameErrorRatio }
	// Ten identical timeouts or gateway errors are an outage however many good writes came first.
	const outageLimits: BreakerLimits = { ...limits, sameErrorRatio: 0 }

	// Consecutive tripped runs. A cluster of games failing the same way can
	// trip the breaker every night (re-scanned games with existing
	// contributions skip before writing, so write attempts stay low), so the
	// exemption is bounded. Past the bound the breaker is stuck: this run
	// charges per-entity failures and keeps checkpointing.
	const tripsKey = `breaker_trips_${entityType}`
	const previousTrips = state.getMetaNumber(tripsKey) ?? 0
	const breakerStuck = previousTrips >= maxBreakerTrips

	let trippedPages = 0

	/**
	 * Queue the failures since the last checkpoint, then move the cursor past
	 * this page. While the breaker trips the page is skipped and the next page
	 * decides again. The breaker counts the whole run, so it trips on the page
	 * where it first trips and on each page after until the ratio recovers;
	 * returns why the walk should stop when that reaches breakerStopPages in a
	 * row (breakerStopPages - 1 pages after the first trip). A failure with no
	 * key stops checkpoints for the run.
	 */
	const advanceCheckpoint = (to: number): string | undefined => {
		if (unkeyedFailures > 0) checkpointing = false
		if (!checkpointing) return undefined
		const trip = (breakerStuck ? null : breakerTrips(entityFailures.map((f) => f.message), writeAttempts, limits))
			?? breakerTrips(systemicFailures.map((f) => f.message), writeAttempts, outageLimits)
		if (trip) {
			trippedPages++
			return trippedPages >= breakerStopPages ? trip : undefined
		}
		trippedPages = 0
		for (const { key, message, kind } of sinceCheckpoint) state.holdForRetry(entityType, key, syncStartedAt, message, kind)
		sinceCheckpoint.length = 0
		state.setLastSyncAt(entityType, Math.min(to, syncStartedAt))
		return undefined
	}

	let batches = 0

	try {
		for await (const { items, offset, checkpoint } of prefetch(pages())) {
			const stop = config.budget?.stop()
			if (stop) {
				result.stopped = stop
				console.warn(`[sync] ${entityType}: the run budget ${config.budget!.describe(stop)}; stopping before offset ${offset}`)
				break
			}

			batches++
			const batchStart = Date.now()
			const writesBefore = writeAttempts
			console.log(`  [sync] ${entityType}: got ${items.length} items at offset ${offset}`)

			const createBatch: PendingRecord[] = []
			const updateBatch: Array<{ key: string; rkey: string; record: Record<string, unknown>; name: string; slug?: string }> = []

			const mapped = await Promise.allSettled(
				items.map((item) => {
					const itemKey = getKey(item)
					return pool.run(async () => {
						const key = itemKey
						const existingUri = state.getEntity(entityType, key)
						totalProcessed++
						if (totalProcessed % 50 === 0) {
							console.log(`  [sync] ${entityType}: processed ${totalProcessed} (current: ${key})`)
						}

						const slug = config.getSlug?.(item)

						// Full scan: skip mapRecord entirely for existing records
						if (!remap && existingUri) {
							return { key, record: null, existingUri, name: key, slug }
						}

						const record = await config.mapRecord(item)
						return { key, record, existingUri, name: (record.name as string) ?? key, slug }
					}).catch((err) => {
						throw new KeyedFailure(itemKey, err)
					})
				}),
			)

			for (const entry of mapped) {
				if (entry.status === 'rejected') {
					const reason = entry.reason instanceof KeyedFailure ? entry.reason.cause : entry.reason
					const failedKey = entry.reason instanceof KeyedFailure ? entry.reason.key : undefined
					console.error(`  [!] ${errorLabel(reason)} ${entityType} sync failed:`, (reason as Error)?.message)
					recordFailure(failedKey, reason)
					continue
				}

				const { key, record, existingUri, name, slug } = entry.value

				// Contribution path: all games go through contributions
				if (contributionClient && record) {
					try {
						const syncResult = await syncGameViaContribution(key, record, contributionClient, {
							onMissingContributorBlobs: config.onMissingContributorBlobs,
							isImageMirrored: config.isImageMirrored,
							restoreContributorBlobs: config.restoreContributorBlobs,
							onContributorBlobsReferenced: config.onContributorBlobsReferenced,
						})

						succeeded(key)
						config.onContributionResult?.(key, syncResult.action)
						if (syncResult.action === 'created') {
							console.log(`  [contributions] ${syncResult.contributionType}: ${name} (${syncResult.uri})`)
							result.created++
						} else {
							result.skipped++
						}
					} catch (err) {
						console.error(`  [!] Contribution failed for ${name}:`, (err as Error).message)
						recordFailure(key, err)
					}
					continue
				}

				// Direct write path (non-game entities) — existing logic unchanged
				if (existingUri) {
					if (!remap || !record) {
						result.skipped++
						continue
					}

					const rkey = existingUri.split('/').pop()!
					const existing = await atproto.getRecord(collection, rkey)
					if (existing && recordsEqual(existing, record, collection)) {
						succeeded(key)
						result.skipped++
						continue
					}

					updateBatch.push({ key, rkey, record, name, slug })
				} else {
					createBatch.push({
						id: key,
						entityType,
						record: record!,
						collection,
						name: `${entityType}: ${name}`,
						slug,
					})
				}
			}

			// Flush updates
			writeAttempts += updateBatch.length
			for (let i = 0; i < updateBatch.length; i += updateBatchSize) {
				const chunk = updateBatch.slice(i, i + updateBatchSize)
				try {
					const results = await atproto.applyUpdates(
						chunk.map((u) => ({ collection, rkey: u.rkey, record: u.record })),
					)
					for (let j = 0; j < chunk.length; j++) {
						const entry = chunk[j]!
						const res = results[j]
						if (res) {
							state.setEntity(entityType, entry.key, res.uri)
							succeeded(entry.key)
							console.log(`  [sync] Updated: ${entry.name} (${res.uri})`)
							const steamId = (entry.record.externalIds as Record<string, unknown> | undefined)?.steam as string | undefined
							if (steamId) {
								state.setSteamMapping(entry.key, steamId, res.uri)
							}
							if (entry.slug && config.happyviewUrl && config.happyviewApiKey) {
								try {
									await putSlugViaXrpc(config.happyviewUrl, config.happyviewApiKey!, res.uri, entry.slug)
								} catch (err) {
									console.error(`  [!] Slug insert failed for ${entry.name}:`, (err as Error).message)
								}
							}
						}
					}
					result.updated += chunk.length
				} catch (err) {
					console.warn(`  [!] Update batch of ${chunk.length} rejected (${(err as Error).message}), falling back to individual puts`)
					for (const entry of chunk) {
						try {
							const { uri } = await atproto.putRecord(collection, entry.rkey, entry.record)
							state.setEntity(entityType, entry.key, uri)
							succeeded(entry.key)
							result.updated++
							console.log(`  [sync] Updated: ${entry.name} (${uri})`)
							const steamId = (entry.record.externalIds as Record<string, unknown> | undefined)?.steam as string | undefined
							if (steamId) {
								state.setSteamMapping(entry.key, steamId, uri)
							}
							if (entry.slug && config.happyviewUrl && config.happyviewApiKey) {
								try {
									await putSlugViaXrpc(config.happyviewUrl, config.happyviewApiKey!, uri, entry.slug)
								} catch (err) {
									console.error(`  [!] Slug insert failed for ${entry.name}:`, (err as Error).message)
								}
							}
						} catch (putErr) {
							console.error(`  [!] ${errorLabel(putErr)} Update failed: ${entry.name}:`, (putErr as Error).message)
							recordFailure(entry.key, putErr)
						}
					}
				}
			}

			// Flush creates
			writeAttempts += createBatch.length
			if (createBatch.length > 0) {
				for (let i = 0; i < createBatch.length; i += 20) {
					const chunk = createBatch.slice(i, i + 20)
					await flushBatch(chunk, atproto, state)
				}
				result.created += createBatch.length
				// flushBatch sends a create it can't make to `failures` itself.
				for (const entry of createBatch) {
					if (state.getEntity(entityType, entry.id)) succeeded(String(entry.id))
				}

				// Populate steam_map for newly created games
				for (const entry of createBatch) {
					const steamId = (entry.record.externalIds as Record<string, unknown> | undefined)?.steam as string | undefined
					if (steamId) {
						const atUri = state.getEntity(entityType, entry.id)
						if (atUri) {
							state.setSteamMapping(String(entry.id), steamId, atUri)
						}
					}
				}

				if (config.getSlug && config.happyviewUrl && config.happyviewApiKey) {
					for (const entry of createBatch) {
						if (entry.slug) {
							const entityUri = state.getEntity(entityType, entry.id)
							if (entityUri) {
								try {
									await putSlugViaXrpc(config.happyviewUrl, config.happyviewApiKey!, entityUri, entry.slug)
								} catch (err) {
									console.error(`  [!] Slug insert failed for ${entry.name}:`, (err as Error).message)
								}
							}
						}
					}
				}
			}

			const batchElapsed = ((Date.now() - batchStart) / 1000).toFixed(1)
			console.log(`  [sync] ${entityType}: offset ${offset + items.length} (batch took ${batchElapsed}s)`)
			config.budget?.spend(writeAttempts - writesBefore)
			const halt = checkpoint === undefined ? undefined : advanceCheckpoint(checkpoint)
			if (halt) {
				console.error(`[sync] [ALERT] ${entityType}: the breaker still trips ${breakerStopPages - 1} page(s) after it first tripped; stopping the walk at the last checkpoint: ${halt}`)
				break
			}
		}
	} catch (err) {
		if (!(err instanceof StopRun)) throw err
		result.aborted = err.message
		console.error(`[sync] [ALERT] ${entityType}: ${err.message}`)
	}

	// A pass the budget stopped before its first batch never had a turn, so
	// its cursor's age says nothing new.
	if (cursorAgeHours > cursorAlertHours && !(result.stopped && batches === 0)) {
		result.cursorAlert = true
		console.warn(`[sync] [ALERT] ${entityType}: the cursor was ${Math.round(cursorAgeHours)}h old at the start of this run (limit ${cursorAlertHours}h). Something has held it back for several runs; check the retryable failures.`)
	}

	// Circuit breakers. When a large share of the run failed per-entity, the
	// cause is almost certainly not the entities (a bad HappyView deploy, say).
	// The same limits over systemic-class failures (timeouts, gateway errors,
	// rate limits) tell a few unlucky requests, which are queued like any
	// other failure, from an outage of the whole path, which holds the cursor.
	const tripped = breakerTrips(entityFailures.map((f) => f.message), writeAttempts, limits)
	const outage = breakerTrips(systemicFailures.map((f) => f.message), writeAttempts, outageLimits)

	/** Charge one failed run to each entity's streak: it joins (or stays in) the retry queue, or is given up. */
	const charge = (failures: QueuedFailure[]) => {
		for (const { key, message, kind } of failures) {
			const runs = state.recordFailedRun(entityType, key, syncStartedAt, message, kind)
			if (runs >= maxFailedRuns) {
				console.error(`  [!] [ALERT] ${entityType} ${key} has failed ${runs} runs in a row; giving up on it and moving it to failures. Last error: ${message.slice(0, 300)}`)
				state.addFailure(entityType, key)
				state.clearFailureStreak(entityType, key)
				result.givenUp++
				result.retryable--
			} else {
				result.queued++
			}
		}
	}

	if (targeted && config.retryQueued) {
		// The retry pass charges per-entity failures without consulting the
		// breaker: its ids are all past failures, so the ratios would trip on
		// almost any of them and nothing would ever be given up. Outage-class
		// failures (5xx, 429, timeouts, network) are never charged here: if the
		// PDS or IGDB goes down during the retry pass, the whole queue would
		// otherwise burn an attempt for something that isn't its fault. They
		// stay queued, marked as tried this run, and an outage alerts.
		if (result.aborted) {
			result.systemic += systemicFailures.length
		} else {
			charge(entityFailures)
			for (const { key, message, kind } of systemicFailures) {
				state.touchRetry(entityType, key, syncStartedAt, message, kind)
				result.queued++
			}
			if (outage) {
				result.systemic++
				console.error(`[sync] [ALERT] ${entityType}: the retry pass looks like an outage; no queued entity was charged for it: ${outage}`)
			}
			if (result.queued > 0) console.warn(`[sync] ${entityType}: ${result.queued} still failing; they stay queued for the next run`)
		}
	} else if (targeted) {
		// A one-off run's failures say nothing about the nightly run, so the
		// breaker count is left alone and no failed run is charged to a streak.
		if (tripped || outage) {
			result.systemic++
			console.error(`[sync] [ALERT] ${entityType}: ${tripped ?? outage}`)
		}
		result.systemic += systemicFailures.length
		if (result.retryable > 0) {
			console.warn(`[sync] ${entityType}: ${result.retryable} retryable failure(s); rerun these ids: ${retryKeys.join(',')}`)
		}
	} else {
		let breakerHolds = false
		if (tripped) {
			result.systemic++
			const trips = previousTrips + 1
			state.setMeta(tripsKey, String(trips))

			if (trips > maxBreakerTrips) {
				console.error(`[sync] [ALERT] [BREAKER STUCK] ${entityType}: the breaker has tripped ${trips} runs in a row (limit ${maxBreakerTrips}); ${tripped}. Charging failures to their games again so the cursor can move. Look at these failures now.`)
				if (!result.aborted) charge(entityFailures)
			} else {
				console.error(`[sync] [ALERT] ${entityType}: ${tripped}; treating the run as systemic (trip ${trips} of ${maxBreakerTrips})`)
				breakerHolds = true
				// Only failures that began with the trip are exempt. A game that was
				// already failing before it keeps its streak moving. Exempt games get
				// no streak during tripped runs, so "has a streak" is the same as
				// "started failing before the first trip".
				const alreadyFailing = entityFailures.filter((f) => state.getFailureStreak(entityType, f.key) > 0)
				if (!result.aborted) charge(alreadyFailing)
			}
		} else {
			state.setMeta(tripsKey, '0')
			if (!result.aborted) charge(entityFailures)
		}
		if (outage) {
			result.systemic++
			console.error(`[sync] [ALERT] ${entityType}: looks like an outage, not individual failures: ${outage}`)
		}

		// A systemic run (an abort, a breaker holding, an outage) keeps the
		// cursor at its last checkpoint, so the next run walks the rest again.
		// Otherwise every retryable failure is in the retry queue and the cursor
		// moves on; the end of the next run retries them by id. A failure with
		// no key can't be queued, so it holds the cursor too.
		const holdCursor = !!result.aborted || breakerHolds || !!outage || unkeyedFailures > 0
		if (holdCursor) {
			result.systemic += systemicFailures.length
			console.warn(`[sync] ${entityType}: ${result.retryable} retryable failure(s) in a systemic run; keeping the cursor at ${cursorLabel(state.getLastSyncAt(entityType))} so the next run walks them again`)
		} else {
			charge(systemicFailures)
			if (result.stopped) {
				console.warn(`[sync] ${entityType}: stopped early; the next run resumes from ${cursorLabel(state.getLastSyncAt(entityType))}`)
			} else {
				state.setLastSyncAt(entityType, syncStartedAt)
				result.cursorAdvanced = true
			}
			if (result.queued > 0) {
				console.warn(`[sync] ${entityType}: ${result.queued} failure(s) queued for retry; the cursor moves on`)
			}
		}
	}
	console.log(`[sync] ${entityType}: done (created=${result.created}, updated=${result.updated}, skipped=${result.skipped}, failed=${result.failed}, retryable=${result.retryable}, queued=${result.queued}, givenUp=${result.givenUp}, systemic=${result.systemic}${result.aborted ? ', aborted' : ''})`)
	return result
}

function cursorLabel(cursor: number | null): string {
	return cursor ? new Date(cursor * 1000).toISOString() : 'none'
}

/** The IGDB id behind a state key, when the key is a bare number. */
function numericKey(key: string): number | undefined {
	return /^\d+$/.test(key) ? Number(key) : undefined
}

/**
 * IGDB ids in this config's retry queue whose last failed run was before
 * `before`: entities an earlier run queued, not ones this run just failed.
 */
export function queuedRetryIds(
	state: Pick<StateManager, 'getRetryQueue'>,
	config: Pick<SyncEntityConfig<{ id: number }>, 'entityType' | 'retryIdOf'>,
	before: number,
): number[] {
	const idOf = config.retryIdOf ?? numericKey
	const ids: number[] = []
	for (const entry of state.getRetryQueue(config.entityType, before)) {
		const id = idOf(entry.key)
		if (id !== undefined) ids.push(id)
	}
	return ids
}

export interface SyncWithRetriesResult {
	/** The incremental (or targeted) pass. */
	result: SyncResult
	/** The retry-queue pass, when one ran. */
	retry?: SyncResult
}

/**
 * A nightly pass, then the retry queue: entities earlier runs queued are
 * synced again by id. An entity that succeeds in either pass leaves the
 * queue; one that fails again is charged another run. The queue is left
 * alone when the pass kept its cursor (a systemic run walks the same changes
 * again next time) and for targeted runs.
 */
export async function syncWithRetryQueue<T extends { id: number }>(
	config: SyncEntityConfig<T>,
	igdb: IGDBClient,
	atproto: AtprotoClient,
	state: StateManager,
): Promise<SyncWithRetriesResult> {
	const startedAt = Math.floor(Date.now() / 1000)
	const result = await syncEntityType(config, igdb, atproto, state)
	if (config.igdbIds || !result.cursorAdvanced) return { result }

	const ids = queuedRetryIds(state, config as SyncEntityConfig<{ id: number }>, startedAt)
	if (ids.length === 0) return { result }
	console.log(`[sync] ${config.entityType}: retrying ${ids.length} queued entit${ids.length === 1 ? 'y' : 'ies'} from earlier runs`)
	const retry = await syncEntityType({ ...config, igdbIds: ids, retryQueued: true }, igdb, atproto, state)

	// A clean retry pass either cleared each entity (success) or charged it
	// (a newer last failed run). One still untouched wasn't returned by IGDB,
	// most likely deleted there, and would otherwise be asked for every night.
	if (retry.systemic === 0 && !retry.aborted && !retry.stopped) {
		const idOf = config.retryIdOf ?? numericKey
		const gone = state.getRetryQueue(config.entityType, startedAt).filter((e) => idOf(e.key) !== undefined)
		for (const entry of gone) state.clearFailureStreak(config.entityType, entry.key)
		if (gone.length > 0) {
			console.warn(`[sync] ${config.entityType}: IGDB returned nothing for ${gone.length} queued id(s); dropped them from the retry queue: ${gone.map((e) => e.key).join(',')}`)
		}
	}
	return { result, retry }
}
