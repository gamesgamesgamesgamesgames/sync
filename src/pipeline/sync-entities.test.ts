import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'
import { existsSync, unlinkSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import Database from 'better-sqlite3'
import { StateManager } from '../state.js'
import { ContributionRequestError, RecordReadError, type ContributionClient } from '../contributions/client.js'
import { RecordUnreadableError } from '../contributions/handler.js'
import { PdsResolutionError } from '../atproto/pds-resolver.js'
import type { IGDBClient } from '../igdb/client.js'
import { BudgetStop, RunBudget } from '../budget.js'
import type { AtprotoClient } from '../atproto/client.js'
import { IGDB_IDS_PAGE_SIZE, breakerTrips, classifyFailure, errorShape, igdbIdWhereClauses, isPermanentFailure, needsAttention, queuedRetryIds, syncEntityType, syncWithRetryQueue, type SyncEntityConfig } from './sync-entities.js'

const PREVIOUS_CURSOR = 1_781_308_800 // 2026-06-13

function fakeIgdb(ids: number[]): IGDBClient {
	return {
		async *paginate() {
			yield { items: ids.map((id) => ({ id })), offset: 0 }
		},
		async *changedSince(_endpoint: string, _fields: string, since: number) {
			yield { items: ids.map((id) => ({ id })), offset: 0, checkpoint: since + 1 }
		},
	} as unknown as IGDBClient
}

function contributionClient(createContribution: (params: { changes: Record<string, unknown> }) => Promise<{ uri: string }>): ContributionClient {
	return {
		getGameByIgdbId: vi.fn(async () => null),
		getGameRecord: vi.fn(async () => null),
		getRecord: vi.fn(async () => null),
		createContribution: vi.fn(createContribution),
	} as unknown as ContributionClient
}

describe('syncEntityType cursor', () => {
	let dbPath: string
	let state: StateManager

	beforeEach(() => {
		dbPath = join(tmpdir(), `sync-test-${Date.now()}-${Math.random().toString(36).slice(2)}.sqlite`)
		state = new StateManager(dbPath)
		state.setLastSyncAt('game', PREVIOUS_CURSOR)
		vi.spyOn(console, 'log').mockImplementation(() => {})
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		vi.spyOn(console, 'error').mockImplementation(() => {})
	})

	afterEach(() => {
		vi.restoreAllMocks()
		state.close()
		for (const suffix of ['', '-wal', '-shm']) {
			const file = dbPath + suffix
			if (existsSync(file)) unlinkSync(file)
		}
	})

	function run(client: ContributionClient, ids = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10], extra: Partial<Parameters<typeof syncEntityType>[0]> = {}) {
		return syncEntityType<{ id: number }>({
			entityType: 'game',
			igdbEndpoint: 'games',
			igdbFields: 'fields name;',
			collection: 'games.gamesgamesgamesgames.game',
			contributionClient: client,
			mapRecord: async (item) => ({ name: `Game ${item.id}`, applicationType: 'game' }),
			...extra,
		} as Parameters<typeof syncEntityType<{ id: number }>>[0], fakeIgdb(ids), {} as AtprotoClient, state)
	}

	const ok = () => contributionClient(async () => ({ uri: 'at://x/c/1' }))
	const failGame = (id: number, err: () => Error) => contributionClient(async (params) => {
		if ((params as { changes: { name?: string } }).changes.name === `Game ${id}`) throw err()
		return { uri: 'at://x/c/1' }
	})

	test('a game that keeps failing with a 500 is queued while the cursor moves on, then given up with an alert after 3 runs', async () => {
		const lua500 = () => new ContributionRequestError('createContribution', 500, 'script error')
		for (let run_ = 1; run_ <= 2; run_++) {
			vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + run_ * 86400) * 1000)
			const r = await run(failGame(2, lua500))
			expect(r.cursorAdvanced).toBe(true)
			expect(r.queued).toBe(1)
			expect(needsAttention(r)).toBe(false)
			expect(state.getFailureStreak('game', '2')).toBe(run_)
		}
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 3 * 86400) * 1000)
		const third = await run(failGame(2, lua500))
		expect(third.givenUp).toBe(1)
		expect(third.queued).toBe(0)
		expect(third.cursorAdvanced).toBe(true)
		expect(needsAttention(third)).toBe(true)
		expect(state.getFailures('game')).toEqual(['2'])
		expect(state.getFailureStreak('game', '2')).toBe(0)
	})

	test('a streak resets when the game succeeds', async () => {
		const lua500 = () => new ContributionRequestError('createContribution', 500, 'script error')
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 86400) * 1000)
		await run(failGame(2, lua500))
		expect(state.getFailureStreak('game', '2')).toBe(1)
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 2 * 86400) * 1000)
		await run(ok())
		expect(state.getFailureStreak('game', '2')).toBe(0)
	})

	test('auth failures never give up on a game, however many runs', async () => {
		const auth = () => new ContributionRequestError('createContribution', 401, 'no DPoP key matching proof thumbprint')
		for (let run_ = 1; run_ <= 5; run_++) {
			vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + run_ * 86400) * 1000)
			const r = await run(failGame(2, auth))
			expect(r.cursorAdvanced).toBe(false)
			expect(r.givenUp).toBe(0)
		}
		expect(state.getFailures('game')).toEqual([])
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR)
	})

	test('a mapRecord rejection is queued against that game and the cursor moves on', async () => {
		const r = await run(ok(), undefined, {
			mapRecord: async (item: { id: number }) => {
				if (item.id === 2) throw new Error('IGDB image download exploded')
				return { name: `Game ${item.id}`, applicationType: 'game' }
			},
		})
		expect(r.failed).toBe(1)
		expect(r.cursorAdvanced).toBe(true)
		expect(state.getFailureStreak('game', '2')).toBe(1)
		expect(state.getRetryQueue('game').map((e) => [e.key, e.errorClass])).toEqual([['2', 'entity']])
	})

	test('a failed direct put is queued and the cursor moves on', async () => {
		state.setEntity('platform', '7', 'at://did:web:x/games.gamesgamesgamesgames.platform/p7')
		state.setLastSyncAt('platform', PREVIOUS_CURSOR)
		const atproto = {
			getRecord: vi.fn(async () => ({ name: 'Old' })),
			applyUpdates: vi.fn(async () => { throw new Error('batch rejected') }),
			putRecord: vi.fn(async () => { throw new Error('PDS 500') }),
		} as unknown as AtprotoClient
		const r = await syncEntityType<{ id: number }>({
			entityType: 'platform',
			igdbEndpoint: 'platforms',
			igdbFields: 'fields name;',
			collection: 'games.gamesgamesgamesgames.platform',
			mapRecord: async () => ({ name: 'New' }),
		}, fakeIgdb([7]), atproto, state)
		expect(r.failed).toBe(1)
		expect(r.cursorAdvanced).toBe(true)
		expect(state.getLastSyncAt('platform')).toBeGreaterThan(PREVIOUS_CURSOR)
		expect(state.getRetryQueue('platform').map((e) => e.key)).toEqual(['7'])
	})

	const range = (n: number) => Array.from({ length: n }, (_, i) => i + 1)
	const nameId = (params: unknown) => Number((params as { changes: { name: string } }).changes.name.split(' ')[1])

	/** A client whose createContribution fails for the games `fail` picks. */
	function writingClient(fail: (id: number) => Error | null): ContributionClient {
		return {
			getGameByIgdbId: vi.fn(async () => null),
			getGameRecord: vi.fn(async () => null),
			getRecord: vi.fn(async () => null),
			createContribution: vi.fn(async (params: unknown) => {
				const err = fail(nameId(params))
				if (err) throw err
				return { uri: 'at://x/c/1' }
			}),
		} as unknown as ContributionClient
	}

	function skippingClient(fail: (id: number) => Error | null, skip: (id: number) => boolean): ContributionClient {
		const client = writingClient(fail)
		// getRecord finding the content-hash rkey means "already submitted": skip without writing.
		let current = 0
		;(client as unknown as { getRecord: unknown }).getRecord = vi.fn(async () => (skip(current) ? { exists: true } : null))
		;(client as unknown as { getGameByIgdbId: unknown }).getGameByIgdbId = vi.fn(async (igdbId: string) => { current = Number(igdbId); return null })
		return client
	}

	test('the breaker divides by write attempts: 6 failures among 6 writes trips it, though 50 games were seen', async () => {
		const lua500 = (id: number) => new ContributionRequestError('createContribution', 500, `script error at game ${id}: field ${id} invalid`)
		const client = skippingClient((id) => (id <= 6 ? lua500(id) : null), (id) => id > 6)
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 86400) * 1000)
		const r = await run(client, range(50))
		expect(client.createContribution).toHaveBeenCalledTimes(6)
		expect(r.systemic).toBe(1)
		expect(state.getFailureStreak('game', '1')).toBe(0)
	})

	test('a few failures among many writes does not trip it, and the games are charged', async () => {
		const client = writingClient((id) => (id <= 6 ? new ContributionRequestError('createContribution', 500, `boom ${id} at://did:web:x/g/${id}`) : null))
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 86400) * 1000)
		const r = await run(client, range(50))
		expect(r.systemic).toBe(0)
		expect(state.getFailureStreak('game', '1')).toBe(1)
	})

	test('many failures sharing one error trip it even at a low ratio', async () => {
		const same = (id: number) => new ContributionRequestError('createContribution', 500, `{"error":"InternalServerError","message":"script error: attempt to index a nil value (field 'changes') for game ${id}"}`)
		const client = writingClient((id) => (id <= 12 ? same(id) : null))
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 86400) * 1000)
		const r = await run(client, range(100))
		expect(r.systemic).toBe(1)
		expect(state.getFailureStreak('game', '1')).toBe(0)
	})

	test('as many failures with different errors at a low ratio do not trip it', async () => {
		const distinct = ['timeout reading body', 'invalid releases', 'name too long', 'bad media', 'unknown platform', 'duplicate slug', 'parent missing', 'engine missing', 'bad rating', 'bad website', 'bad video', 'bad keywords']
		const client = writingClient((id) => (id <= 12 ? new ContributionRequestError('createContribution', 500, distinct[id - 1]!) : null))
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 86400) * 1000)
		const r = await run(client, range(100))
		expect(r.systemic).toBe(0)
		expect(state.getFailureStreak('game', '12')).toBe(1)
	})

	const day = (n: number) => vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + n * 86400) * 1000)
	const clusterError = (id: number) => new ContributionRequestError('createContribution', 500, `script error: unknown applicationType for game ${id}`)

	test('the breaker exempts a new cluster for 3 tripped runs, then charges it and the cursor moves on', async () => {
		// 6 games fail the same way; the other 44 already have their contribution and skip before writing.
		const client = skippingClient((id) => (id <= 6 ? clusterError(id) : null), (id) => id > 6)
		for (let n = 1; n <= 3; n++) {
			day(n)
			const r = await run(client, range(50))
			expect(r.systemic).toBe(1)
			expect(state.getFailureStreak('game', '1')).toBe(0)
		}
		const err = vi.spyOn(console, 'error').mockImplementation(() => {})
		day(4)
		let r = await run(client, range(50))
		expect(err.mock.calls.some((c) => String(c[0]).includes('[BREAKER STUCK]'))).toBe(true)
		expect(state.getFailureStreak('game', '1')).toBe(1)
		day(5); await run(client, range(50))
		day(6); r = await run(client, range(50))
		expect(r.givenUp).toBe(6)
		expect(r.cursorAdvanced).toBe(true)
		expect(state.getFailures('game').sort()).toEqual(['1', '2', '3', '4', '5', '6'])
	})

	test('a game already failing before the breaker trips keeps its streak moving', async () => {
		// Night 1: only game 1 fails. No trip; it gets a streak.
		const lone = skippingClient((id) => (id === 1 ? new ContributionRequestError('createContribution', 500, 'bad releases') : null), () => false)
		day(1)
		const first = await run(lone, range(50))
		expect(first.systemic).toBe(0)
		expect(state.getFailureStreak('game', '1')).toBe(1)
		// Nights 2-3: a cluster appears and trips the breaker; game 1 is still failing.
		const cluster = skippingClient((id) => (id <= 7 ? clusterError(id) : null), (id) => id > 7)
		day(2); await run(cluster, range(50))
		expect(state.getFailureStreak('game', '1')).toBe(2)
		expect(state.getFailureStreak('game', '2')).toBe(0)
		day(3); const third = await run(cluster, range(50))
		expect(third.systemic).toBe(1)
		expect(state.getFailures('game')).toEqual(['1'])
		expect(state.getFailureStreak('game', '2')).toBe(0)
	})

	test('a permanent failure clears the game\'s streak', async () => {
		let status = 500
		const client = writingClient((id) => (id === 1 ? new ContributionRequestError('createContribution', status, 'refused') : null))
		day(1); await run(client)
		expect(state.getFailureStreak('game', '1')).toBe(1)
		status = 400
		day(2); await run(client)
		expect(state.getFailures('game')).toEqual(['1'])
		expect(state.getFailureStreak('game', '1')).toBe(0)
	})

	/** getGame finds every game; the stored-record read fails for the ids in `unreadable`. */
	function readClient(unreadable: (id: number) => boolean): ContributionClient {
		return {
			getGameByIgdbId: vi.fn(async (igdbId: string) => ({ uri: `at://did:web:g/games.gamesgamesgamesgames.game/${igdbId}`, record: {} })),
			getGameRecord: vi.fn(async (uri: string) => {
				const id = Number(uri.split('/').pop())
				return unreadable(id) ? null : { uri, cid: `bafy${id}`, value: { name: 'old' } }
			}),
			getRecord: vi.fn(async () => null),
			canReadRepo: vi.fn(() => true),
			createContribution: vi.fn(async () => ({ uri: 'at://x/c/1' })),
		} as unknown as ContributionClient
	}

	test('one unreadable game among many is queued, and given up after 3 runs', async () => {
		const client = readClient((id) => id === 7)
		for (let n = 1; n <= 2; n++) {
			day(n)
			const r = await run(client, range(50))
			expect(r.systemic).toBe(0)
			expect(r.cursorAdvanced).toBe(true)
			expect(state.getFailureStreak('game', '7')).toBe(n)
		}
		day(3)
		const third = await run(client, range(50))
		expect(third.givenUp).toBe(1)
		expect(third.cursorAdvanced).toBe(true)
		expect(state.getFailures('game')).toEqual(['7'])
	})

	test('every game unreadable (a broken read path) trips the breaker, and no game is charged while it holds', async () => {
		const client = readClient(() => true)
		for (let n = 1; n <= 3; n++) {
			day(n)
			const r = await run(client, range(50))
			expect(r.systemic).toBe(1)
			expect(r.givenUp).toBe(0)
			expect(r.cursorAdvanced).toBe(false)
		}
		expect(state.getFailureStreak('game', '1')).toBe(0)
		expect(state.getFailures('game')).toEqual([])
		expect(client.createContribution).not.toHaveBeenCalled()
	})

	test('the pipeline passes isImageMirrored through to correction rkeys', async () => {
		const media = [{ blob: { $type: 'blob', ref: { $link: 'bafyM' }, mimeType: 'image/jpeg', size: 1 }, mediaType: 'cover', igdbImageId: 'coM' }]
		const rkeys: string[] = []
		const client = {
			getGameByIgdbId: vi.fn(async (id: string) => ({ uri: `at://did:web:g/games.gamesgamesgamesgames.game/${id}`, record: {} })),
			getGameRecord: vi.fn(async (uri: string) => ({ uri, cid: 'bafyBase', value: {} })),
			getRecord: vi.fn(async () => null),
			canReadRepo: vi.fn(() => true),
			createContribution: vi.fn(async (p: { rkey: string }) => { rkeys.push(p.rkey); return { uri: 'at://x/c/1' } }),
		} as unknown as ContributionClient
		const mapRecord = async () => ({ name: 'x', media })
		day(1); await run(client, [1], { mapRecord, isImageMirrored: () => false })
		day(2); await run(client, [1], { mapRecord, isImageMirrored: () => true })
		expect(rkeys).toHaveLength(2)
		expect(rkeys[0]).not.toBe(rkeys[1])
	})

	test('a run that does not trip resets the trip count', async () => {
		const cluster = skippingClient((id) => (id <= 6 ? clusterError(id) : null), (id) => id > 6)
		day(1); await run(cluster, range(50))
		day(2); await run(cluster, range(50))
		day(3); await run(ok())
		expect(state.getMetaNumber('breaker_trips_game')).toBe(0)
		day(4); const r = await run(cluster, range(50))
		expect(r.systemic).toBe(1)
		expect(state.getFailureStreak('game', '1')).toBe(0)
	})

	test('a lone 502 from HappyView is queued as systemic, and the cursor moves on without an alert', async () => {
		const gateway = () => new ContributionRequestError('getGame', 502, 'Bad Gateway')
		day(1)
		const r = await run(failGame(2, gateway))
		expect(r.systemic).toBe(0)
		expect(r.queued).toBe(1)
		expect(needsAttention(r)).toBe(false)
		expect(r.cursorAdvanced).toBe(true)
		expect(state.getRetryQueue('game').map((e) => [e.key, e.errorClass])).toEqual([['2', 'systemic']])
	})

	test('502s across the run are an outage: the cursor holds and no game is charged', async () => {
		const client = writingClient(() => new ContributionRequestError('createContribution', 502, 'Bad Gateway'))
		for (let n = 1; n <= 4; n++) {
			day(n)
			const r = await run(client, range(50))
			expect(r.systemic).toBeGreaterThan(1)
			expect(needsAttention(r)).toBe(true)
			expect(r.cursorAdvanced).toBe(false)
			expect(r.queued).toBe(0)
		}
		expect(state.getRetryQueue('game')).toEqual([])
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR)
	})

	test('the first 401 from createContribution stops the run', async () => {
		const client = contributionClient(async () => {
			throw new ContributionRequestError('createContribution', 401, 'no DPoP key matching proof thumbprint')
		})
		const r = await run(client)
		expect(r.aborted).toMatch(/refused the sync account/)
		expect(client.createContribution).toHaveBeenCalledTimes(1)
		expect(r.cursorAdvanced).toBe(false)
		expect(needsAttention(r)).toBe(true)
	})

	test('a 403 from createContribution also stops the run', async () => {
		const client = contributionClient(async () => {
			throw new ContributionRequestError('createContribution', 403, 'forbidden')
		})
		const r = await run(client)
		expect(r.aborted).toBeDefined()
		expect(client.createContribution).toHaveBeenCalledTimes(1)
	})

	test('a clean run needs no attention; a stale cursor does', async () => {
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 86400) * 1000)
		const clean = await run(ok())
		expect(needsAttention(clean)).toBe(false)
		state.setLastSyncAt('game', PREVIOUS_CURSOR)
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 4 * 86400) * 1000)
		const stale = await run(ok())
		expect(stale.cursorAlert).toBe(true)
		expect(needsAttention(stale)).toBe(true)
	})

	test('warns when the cursor is older than the alert threshold', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 4 * 86400) * 1000)
		await run(ok())
		expect(warn.mock.calls.some((c) => String(c[0]).includes('[ALERT]'))).toBe(true)
	})

	test('advances the cursor when every game succeeds', async () => {
		const result = await run(contributionClient(async () => ({ uri: 'at://x/c/1' })))

		expect(result.created).toBe(10)
		expect(result.cursorAdvanced).toBe(true)
		expect(state.getLastSyncAt('game')).toBeGreaterThan(PREVIOUS_CURSOR)
	})

	test('queues a game that hit a rate limit and moves the cursor on', async () => {
		let n = 0
		const client = contributionClient(async () => {
			n++
			if (n === 2) throw new ContributionRequestError('createContribution', 429, 'RateLimited')
			return { uri: `at://x/c/${n}` }
		})

		const result = await run(client)

		expect(result.failed).toBe(1)
		expect(result.retryable).toBe(1)
		expect(result.queued).toBe(1)
		expect(result.cursorAdvanced).toBe(true)
		expect(state.getLastSyncAt('game')).toBeGreaterThan(PREVIOUS_CURSOR)
		expect(state.getFailureStreak('game', '2')).toBe(1)
	})

	test('keeps the cursor on an auth failure', async () => {
		const client = contributionClient(async () => {
			throw new ContributionRequestError('createContribution', 401, 'no DPoP key matching proof thumbprint')
		})

		const result = await run(client)

		expect(result.cursorAdvanced).toBe(false)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR)
	})

	test('keeps the cursor on an unexpected error from our own code', async () => {
		const client = contributionClient(async () => {
			throw new TypeError("Cannot read properties of undefined (reading 'uri')")
		})

		const result = await run(client)

		expect(result.cursorAdvanced).toBe(false)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR)
	})

	test('records a permanent refusal for review and still advances', async () => {
		let n = 0
		const client = contributionClient(async () => {
			n++
			if (n === 1) throw new ContributionRequestError('createContribution', 400, 'invalid field in changes: foo')
			return { uri: `at://x/c/${n}` }
		})

		const result = await run(client)

		expect(result.failed).toBe(1)
		expect(result.retryable).toBe(0)
		expect(result.cursorAdvanced).toBe(true)
		expect(state.getFailures('game')).toEqual(['1'])
	})
})

describe('breakerTrips', () => {
	const limits = { ratio: 0.2, minFailures: 5, sameError: 10, sameErrorRatio: 0.05 }

	test('never trips below the minimum, even at 100%', () => {
		expect(breakerTrips(['a', 'b', 'c', 'd'], 0, limits)).toBeNull()
	})

	test('trips on the ratio of failures to write attempts', () => {
		expect(breakerTrips(['a', 'b', 'c', 'd', 'e'], 20, limits)).toMatch(/write attempts/)
		expect(breakerTrips(['a', 'b', 'c', 'd', 'e'], 30, limits)).toBeNull()
	})

	test('trips when enough failures share one error shape and are more than 5% of writes', () => {
		const msgs = Array.from({ length: 10 }, (_, i) => `script error for game ${i} at at://did:web:x/g/${i}`)
		expect(breakerTrips(msgs, 100, limits)).toMatch(/share one error/)
		expect(breakerTrips(msgs, 1000, limits)).toBeNull()
	})

	test('a few hundred identical failures in a 10k-write run do not trip it', () => {
		const msgs = Array.from({ length: 297 }, (_, i) => `createContribution returned 500: {"error":"script_error","line":null,"message":"PDS createRecord failed for ${i}"}`)
		expect(breakerTrips(msgs, 10_202, limits)).toBeNull()
	})
})

describe('errorShape', () => {
	test('drops ids, uris, dids and quoted values', () => {
		expect(errorShape(`Failed for "Portal 2": game 42 at at://did:web:g/x/1 by did:plc:abc`)).toBe(errorShape(`Failed for "Half-Life": game 7 at at://did:web:g/x/2 by did:plc:xyz`))
	})

	test('keeps different causes apart', () => {
		expect(errorShape('invalid releases')).not.toBe(errorShape('name too long'))
	})
})

describe('classifyFailure', () => {
	test.each([
		[400, 'permanent'],
		[404, 'permanent'],
		[401, 'systemic'],
		[403, 'systemic'],
		[408, 'systemic'],
		[429, 'systemic'],
		[500, 'entity'],
		[502, 'systemic'],
		[503, 'systemic'],
		[504, 'systemic'],
	])('status %i → %s', (status, kind) => {
		expect(classifyFailure(new ContributionRequestError('x', status, ''))).toBe(kind)
	})

	test('record-read failures: transport trouble is systemic, a bad record or DID is the game\'s', () => {
		expect(classifyFailure(new RecordUnreadableError('at://x/g/1', '602'))).toBe('entity')
		expect(classifyFailure(new RecordReadError('at://x/g/1', 400, 'InvalidRequest: Could not find repo'))).toBe('entity')
		expect(classifyFailure(new RecordReadError('at://x/g/1', 0, 'response exceeds the cap'))).toBe('entity')
		expect(classifyFailure(new RecordReadError('at://x/g/1', 503, 'Service Unavailable'))).toBe('systemic')
		expect(classifyFailure(new RecordReadError('at://x/g/1', 429, 'RateLimited'))).toBe('systemic')
		expect(classifyFailure(new PdsResolutionError('did:web:x', 'no atproto_pds service'))).toBe('entity')
		expect(classifyFailure(new PdsResolutionError('did:plc:x', 'returned 410'))).toBe('entity')
		expect(classifyFailure(new PdsResolutionError('did:web:x', 'fetch failed', true))).toBe('systemic')
		const timeout = new Error('The operation was aborted due to timeout'); timeout.name = 'TimeoutError'
		expect(classifyFailure(timeout)).toBe('systemic')
	})

	test('network errors are systemic', () => {
		expect(classifyFailure(new TypeError('fetch failed'))).toBe('systemic')
	})

	test('our own bugs are per-entity', () => {
		expect(classifyFailure(new TypeError("Cannot read properties of undefined (reading 'uri')"))).toBe('entity')
	})
})

describe('isPermanentFailure', () => {
	test.each([
		[400, true],
		[404, true],
		[422, true],
		[401, false],
		[403, false],
		[408, false],
		[429, false],
		[500, false],
		[503, false],
	])('status %i → %s', (status, expected) => {
		expect(isPermanentFailure(new ContributionRequestError('x', status, ''))).toBe(expected)
	})

	test('other errors are not permanent', () => {
		expect(isPermanentFailure(new Error('fetch failed'))).toBe(false)
	})
})

describe('syncEntityType with igdbIds', () => {
	let dbPath: string
	let state: StateManager

	beforeEach(() => {
		dbPath = join(tmpdir(), `sync-test-${Date.now()}-${Math.random().toString(36).slice(2)}.sqlite`)
		state = new StateManager(dbPath)
		vi.spyOn(console, 'log').mockImplementation(() => {})
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		vi.spyOn(console, 'error').mockImplementation(() => {})
	})

	afterEach(() => {
		vi.restoreAllMocks()
		state.close()
		for (const suffix of ['', '-wal', '-shm']) {
			const file = dbPath + suffix
			if (existsSync(file)) unlinkSync(file)
		}
	})

	/** An IGDB fake that records each paginate call and returns the ids its where clause names. */
	function recordingIgdb() {
		const calls: Array<{ startOffset: number; where: string }> = []
		const igdb = {
			async *paginate(_endpoint: string, _fields: string, startOffset: number, where: string) {
				calls.push({ startOffset, where })
				const ids = /^where id = \(([\d,]+)\);$/.exec(where)?.[1]?.split(',').map(Number) ?? [1, 2, 3]
				yield { items: ids.map((id) => ({ id })), offset: startOffset }
			},
			async *changedSince(_endpoint: string, _fields: string, since: number) {
				calls.push({ startOffset: 0, where: `changedSince: updated_at > ${since}` })
				yield { items: [1, 2, 3].map((id) => ({ id })), offset: 0, checkpoint: since + 1 }
			},
		} as unknown as IGDBClient
		return { igdb, calls }
	}

	function run(igdb: IGDBClient, client: ContributionClient, extra: Partial<Parameters<typeof syncEntityType>[0]> = {}) {
		return syncEntityType<{ id: number }>({
			entityType: 'game',
			igdbEndpoint: 'games',
			igdbFields: 'fields name;',
			collection: 'games.gamesgamesgamesgames.game',
			contributionClient: client,
			mapRecord: async (item) => ({ name: `Game ${item.id}`, applicationType: 'game' }),
			...extra,
		} as Parameters<typeof syncEntityType<{ id: number }>>[0], igdb, {} as AtprotoClient, state)
	}

	const ok = () => contributionClient(async () => ({ uri: 'at://x/c/1' }))

	test('one where clause per page of 500 ids', () => {
		expect(IGDB_IDS_PAGE_SIZE).toBe(500)
		const ids = Array.from({ length: 1001 }, (_, i) => i + 1)
		const clauses = igdbIdWhereClauses(ids)
		expect(clauses).toHaveLength(3)
		expect(clauses[0]).toBe(`where id = (${ids.slice(0, 500).join(',')});`)
		expect(clauses[1]).toBe(`where id = (${ids.slice(500, 1000).join(',')});`)
		expect(clauses[2]).toBe('where id = (1001);')
		expect(igdbIdWhereClauses(ids.slice(0, 500))).toHaveLength(1)
		expect(igdbIdWhereClauses(ids.slice(0, 501))).toHaveLength(2)
		expect(igdbIdWhereClauses([])).toEqual([])
	})

	test('pages through every id, from offset 0, instead of updated_at', async () => {
		state.setLastSyncAt('game', PREVIOUS_CURSOR)
		const { igdb, calls } = recordingIgdb()
		const ids = Array.from({ length: 1200 }, (_, i) => 10_000 + i)
		const client = ok()
		const r = await run(igdb, client, { igdbIds: ids, startOffset: 42 })
		expect(calls.map((c) => c.where)).toEqual(igdbIdWhereClauses(ids))
		expect(calls.every((c) => c.startOffset === 0)).toBe(true)
		expect(calls.some((c) => c.where.includes('updated_at'))).toBe(false)
		expect(client.createContribution).toHaveBeenCalledTimes(1200)
		expect(r.created).toBe(1200)
	})

	test('never writes the cursor, with or without one, even on a clean run', async () => {
		const { igdb } = recordingIgdb()
		const r1 = await run(igdb, ok(), { igdbIds: [1, 2] })
		expect(r1.cursorAdvanced).toBe(false)
		expect(state.getLastSyncAt('game')).toBeNull()

		state.setLastSyncAt('game', PREVIOUS_CURSOR)
		const r2 = await run(igdb, ok(), { igdbIds: [1, 2] })
		expect(r2.cursorAdvanced).toBe(false)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR)
	})

	test('charges no failed run to a streak, leaves the breaker count alone, and ignores a stale cursor', async () => {
		state.setLastSyncAt('game', PREVIOUS_CURSOR) // months old: the nightly run would alert
		state.setMeta('breaker_trips_game', '2')
		const { igdb } = recordingIgdb()
		const lua500 = contributionClient(async () => { throw new ContributionRequestError('createContribution', 500, 'script error') })
		const r = await run(igdb, lua500, { igdbIds: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10] })
		expect(r.cursorAlert).toBe(false)
		expect(r.retryable).toBe(10)
		expect(r.systemic).toBe(1) // the breaker still reports it
		expect(state.getMetaNumber('breaker_trips_game')).toBe(2)
		expect(state.getFailureStreak('game', '1')).toBe(0)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR)
	})

	test('maps games already in state, which a full scan would skip', async () => {
		state.setEntity('game', '1', 'at://did:web:x/games.gamesgamesgamesgames.game/g1')
		const { igdb } = recordingIgdb()
		const mapRecord = vi.fn(async (item: { id: number }) => ({ name: `Game ${item.id}`, applicationType: 'game' }))
		await run(igdb, ok(), { igdbIds: [1], mapRecord })
		expect(mapRecord).toHaveBeenCalledTimes(1)
	})

	test('without igdbIds the run walks what changed since the cursor, then moves it', async () => {
		state.setLastSyncAt('game', PREVIOUS_CURSOR)
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 86400) * 1000)
		const { igdb, calls } = recordingIgdb()
		const r = await run(igdb, ok(), { startOffset: 0 })
		expect(calls).toEqual([{ startOffset: 0, where: `changedSince: updated_at > ${PREVIOUS_CURSOR}` }])
		expect(r.cursorAdvanced).toBe(true)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR + 86400)
	})
})

describe('the retry queue', () => {
	let dbPath: string
	let state: StateManager

	beforeEach(() => {
		dbPath = join(tmpdir(), `sync-test-${Date.now()}-${Math.random().toString(36).slice(2)}.sqlite`)
		state = new StateManager(dbPath)
		state.setLastSyncAt('game', PREVIOUS_CURSOR)
		vi.spyOn(console, 'log').mockImplementation(() => {})
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		vi.spyOn(console, 'error').mockImplementation(() => {})
	})

	afterEach(() => {
		vi.restoreAllMocks()
		state.close()
		for (const suffix of ['', '-wal', '-shm']) {
			const file = dbPath + suffix
			if (existsSync(file)) unlinkSync(file)
		}
	})

	const day = (n: number) => vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + n * 86400) * 1000)

	/** IGDB returning `changed` for the incremental query and the named ids for a targeted one; records what was asked. */
	function igdbWith(changed: number[]) {
		const asked: number[][] = []
		const igdb = {
			async *paginate(_endpoint: string, _fields: string, _offset: number, where: string) {
				const ids = /^where id = \(([\d,]+)\);$/.exec(where)?.[1]?.split(',').map(Number)
				if (ids) asked.push(ids)
				yield { items: (ids ?? changed).map((id) => ({ id })), offset: 0 }
			},
			async *changedSince(_endpoint: string, _fields: string, since: number) {
				yield { items: changed.map((id) => ({ id })), offset: 0, checkpoint: since + 1 }
			},
		} as unknown as IGDBClient
		return { igdb, asked }
	}

	/** createContribution fails with a 500 for the games in `failing` (a live set the test can change). */
	function clientFailing(failing: Set<number>): ContributionClient {
		return {
			getGameByIgdbId: vi.fn(async () => null),
			getGameRecord: vi.fn(async () => null),
			getRecord: vi.fn(async () => null),
			createContribution: vi.fn(async (params: { changes: { name: string } }) => {
				const id = Number(params.changes.name.split(' ')[1])
				if (failing.has(id)) throw new ContributionRequestError('createContribution', 500, `script error for game ${id}`)
				return { uri: `at://x/c/${id}` }
			}),
		} as unknown as ContributionClient
	}

	function config(client: ContributionClient, extra: Partial<SyncEntityConfig<{ id: number }>> = {}): SyncEntityConfig<{ id: number }> {
		return {
			entityType: 'game',
			igdbEndpoint: 'games',
			igdbFields: 'fields name;',
			collection: 'games.gamesgamesgamesgames.game',
			contributionClient: client,
			mapRecord: async (item) => ({ name: `Game ${item.id}`, applicationType: 'game' }),
			...extra,
		}
	}

	test('a game queued last night is retried by id at the end of the next run, and leaves the queue when it succeeds', async () => {
		const failing = new Set([2])
		day(1)
		const first = await syncWithRetryQueue(config(clientFailing(failing)), igdbWith([1, 2, 3]).igdb, {} as AtprotoClient, state)
		expect(first.result.cursorAdvanced).toBe(true)
		// Not retried in the run that queued it.
		expect(first.retry).toBeUndefined()
		expect(state.getRetryQueue('game').map((e) => e.key)).toEqual(['2'])

		failing.clear()
		day(2)
		const { igdb, asked } = igdbWith([4, 5])
		const second = await syncWithRetryQueue(config(clientFailing(failing)), igdb, {} as AtprotoClient, state)
		expect(asked).toEqual([[2]])
		expect(second.retry?.created).toBe(1)
		expect(state.getRetryQueue('game')).toEqual([])
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR + 2 * 86400)
	})

	test('a queued game that IGDB changes again and succeeds in the incremental pass leaves the queue, with no retry pass', async () => {
		const failing = new Set([2])
		day(1); await syncWithRetryQueue(config(clientFailing(failing)), igdbWith([1, 2]).igdb, {} as AtprotoClient, state)
		failing.clear()
		day(2)
		const { igdb, asked } = igdbWith([2, 3])
		const second = await syncWithRetryQueue(config(clientFailing(failing)), igdb, {} as AtprotoClient, state)
		expect(second.retry).toBeUndefined()
		expect(asked).toEqual([])
		expect(state.getRetryQueue('game')).toEqual([])
	})

	test('a game failing in the incremental pass is charged once and not retried again in the same run', async () => {
		const failing = new Set([2])
		day(1); await syncWithRetryQueue(config(clientFailing(failing)), igdbWith([1, 2]).igdb, {} as AtprotoClient, state)
		day(2)
		const { igdb, asked } = igdbWith([2])
		const second = await syncWithRetryQueue(config(clientFailing(failing)), igdb, {} as AtprotoClient, state)
		expect(second.retry).toBeUndefined()
		expect(asked).toEqual([])
		expect(state.getFailureStreak('game', '2')).toBe(2)
	})

	test('a game that keeps failing its retries is given up after 3 runs, and the run alerts', async () => {
		const failing = new Set([2])
		const client = clientFailing(failing)
		day(1); await syncWithRetryQueue(config(client), igdbWith([1, 2]).igdb, {} as AtprotoClient, state)
		day(2)
		const second = await syncWithRetryQueue(config(client), igdbWith([3]).igdb, {} as AtprotoClient, state)
		expect(second.retry?.queued).toBe(1)
		expect(needsAttention(second.retry!)).toBe(false)
		expect(state.getFailureStreak('game', '2')).toBe(2)
		day(3)
		const third = await syncWithRetryQueue(config(client), igdbWith([4]).igdb, {} as AtprotoClient, state)
		expect(third.retry?.givenUp).toBe(1)
		expect(needsAttention(third.retry!)).toBe(true)
		expect(state.getFailures('game')).toEqual(['2'])
		expect(state.getRetryQueue('game')).toEqual([])
		// Given up: no more retries.
		day(4)
		const fourth = await syncWithRetryQueue(config(client), igdbWith([5]).igdb, {} as AtprotoClient, state)
		expect(fourth.retry).toBeUndefined()
	})

	test('the retry pass charges every failure, though all its ids failing would trip the breaker', async () => {
		const failing = new Set(range(12))
		const client = clientFailing(failing)
		// Twelve games fail on night 1 among many writes, so they're queued.
		day(1)
		const first = await syncWithRetryQueue(config(client, { breakerSameError: 100 }), igdbWith(range(100)).igdb, {} as AtprotoClient, state)
		expect(first.result.queued).toBe(12)
		day(2)
		const second = await syncWithRetryQueue(config(client), igdbWith([200]).igdb, {} as AtprotoClient, state)
		expect(second.retry?.systemic).toBe(0)
		expect(second.retry?.queued).toBe(12)
		expect(state.getFailureStreak('game', '1')).toBe(2)
	})

	test('an outage during the retry pass charges no queued item, however many nights it lasts', async () => {
		const failing = new Set(range(6))
		day(1)
		await syncWithRetryQueue(config(clientFailing(failing), { breakerSameError: 100 }), igdbWith(range(100)).igdb, {} as AtprotoClient, state)
		expect(state.getRetryQueue('game')).toHaveLength(6)
		for (let n = 2; n <= 6; n++) {
			day(n)
			// The incremental pass (game 200) works; every retry hits a 503.
			const client = {
				getGameByIgdbId: vi.fn(async (id: string) => {
					if (id !== '200') throw new ContributionRequestError('getGame', 503, 'Service Unavailable')
					return null
				}),
				getRecord: vi.fn(async () => null),
				createContribution: vi.fn(async () => ({ uri: 'at://x/c/1' })),
			} as unknown as ContributionClient
			const r = await syncWithRetryQueue(config(client), igdbWith([200]).igdb, {} as AtprotoClient, state)
			expect(r.retry?.givenUp).toBe(0)
			expect(r.retry?.systemic).toBe(1)
			expect(needsAttention(r.retry!)).toBe(true)
		}
		expect(state.getFailures('game')).toEqual([])
		expect(state.getRetryQueue('game').map((e) => [e.runs, e.errorClass])).toEqual(Array(6).fill([1, 'systemic']))
	})

	test('a lone timeout in the retry pass keeps the item queued without charging it or alerting', async () => {
		const failing = new Set([2])
		day(1); await syncWithRetryQueue(config(clientFailing(failing)), igdbWith([1, 2]).igdb, {} as AtprotoClient, state)
		day(2)
		const client = {
			getGameByIgdbId: vi.fn(async (id: string) => {
				if (id === '2') { const e = new Error('timed out'); e.name = 'TimeoutError'; throw e }
				return null
			}),
			getRecord: vi.fn(async () => null),
			createContribution: vi.fn(async () => ({ uri: 'at://x/c/1' })),
		} as unknown as ContributionClient
		const r = await syncWithRetryQueue(config(client), igdbWith([3]).igdb, {} as AtprotoClient, state)
		expect(r.retry?.queued).toBe(1)
		expect(needsAttention(r.retry!)).toBe(false)
		expect(state.getRetryQueue('game').map((e) => [e.key, e.runs, e.errorClass])).toEqual([['2', 1, 'systemic']])
	})

	test('a retry pass that stops on an auth refusal charges nothing', async () => {
		const failing = new Set([2])
		day(1); await syncWithRetryQueue(config(clientFailing(failing)), igdbWith([1, 2]).igdb, {} as AtprotoClient, state)
		day(2)
		let calls = 0
		const client = {
			getGameByIgdbId: vi.fn(async () => null),
			getRecord: vi.fn(async () => null),
			// The incremental pass's one write works; the retry's is refused.
			createContribution: vi.fn(async () => {
				if (++calls > 1) throw new ContributionRequestError('createContribution', 401, 'refused')
				return { uri: 'at://x/c/1' }
			}),
		} as unknown as ContributionClient
		const second = await syncWithRetryQueue(config(client), igdbWith([3]).igdb, {} as AtprotoClient, state)
		expect(second.retry?.aborted).toBeDefined()
		expect(state.getFailureStreak('game', '2')).toBe(1)
	})

	test('a queued id IGDB no longer returns is dropped from the queue', async () => {
		const failing = new Set([2, 3])
		day(1); await syncWithRetryQueue(config(clientFailing(failing)), igdbWith([1, 2, 3]).igdb, {} as AtprotoClient, state)
		failing.clear()
		day(2)
		// IGDB answers the targeted query for 2 and 3 with game 2 only.
		const igdb = {
			async *paginate() {
				yield { items: [{ id: 2 }], offset: 0 }
			},
			async *changedSince(_e: string, _f: string, since: number) {
				yield { items: [{ id: 9 }], offset: 0, checkpoint: since + 1 }
			},
		} as unknown as IGDBClient
		const second = await syncWithRetryQueue(config(clientFailing(failing)), igdb, {} as AtprotoClient, state)
		expect(second.retry?.created).toBe(1)
		expect(state.getRetryQueue('game')).toEqual([])
	})

	test('no retry pass when the incremental pass kept its cursor', async () => {
		const failing = new Set([2])
		day(1); await syncWithRetryQueue(config(clientFailing(failing)), igdbWith([1, 2]).igdb, {} as AtprotoClient, state)
		day(2)
		const outage = {
			getGameByIgdbId: vi.fn(async () => { throw new ContributionRequestError('getGame', 503, 'Service Unavailable') }),
		} as unknown as ContributionClient
		const { igdb, asked } = igdbWith(range(20))
		const second = await syncWithRetryQueue(config(outage), igdb, {} as AtprotoClient, state)
		expect(second.result.cursorAdvanced).toBe(false)
		expect(second.retry).toBeUndefined()
		expect(asked).toEqual([])
		expect(state.getFailureStreak('game', '2')).toBe(1)
	})

	test('a one-off --igdb-ids run clears queued games that succeed but charges none that fail', async () => {
		const failing = new Set([2, 3])
		day(1); await syncWithRetryQueue(config(clientFailing(failing)), igdbWith([1, 2, 3]).igdb, {} as AtprotoClient, state)
		failing.delete(2)
		day(2)
		const r = await syncWithRetryQueue(config(clientFailing(failing), { igdbIds: [2, 3] }), igdbWith([]).igdb, {} as AtprotoClient, state)
		expect(r.retry).toBeUndefined()
		expect(state.getRetryQueue('game').map((e) => [e.key, e.runs])).toEqual([['3', 1]])
	})

	test('queuedRetryIds maps keys through retryIdOf and skips other configs\' keys', () => {
		for (const key of ['c_5', 'f_9', 'c_12']) state.recordFailedRun('collection', key, 100, 'boom', 'entity')
		const collections = { entityType: 'collection' as const, retryIdOf: (k: string) => (/^c_\d+$/.test(k) ? Number(k.slice(2)) : undefined) }
		const franchises = { entityType: 'collection' as const, retryIdOf: (k: string) => (/^f_\d+$/.test(k) ? Number(k.slice(2)) : undefined) }
		expect(queuedRetryIds(state, collections, 200).sort((a, b) => a - b)).toEqual([5, 12])
		expect(queuedRetryIds(state, franchises, 200)).toEqual([9])
		// Only entries whose last failed run was before `before`.
		expect(queuedRetryIds(state, collections, 100)).toEqual([])
	})

	test('an older state DB gains the error_class column and keeps its streaks', () => {
		state.close()
		unlinkSync(dbPath)
		const raw = new Database(dbPath)
		raw.exec('CREATE TABLE failure_streaks (type TEXT NOT NULL, igdb_id TEXT NOT NULL, runs INTEGER NOT NULL, last_run_at INTEGER NOT NULL, last_error TEXT, PRIMARY KEY (type, igdb_id))')
		raw.prepare('INSERT INTO failure_streaks VALUES (?, ?, ?, ?, ?)').run('game', '42', 2, 100, 'old error')
		raw.close()
		state = new StateManager(dbPath)
		expect(state.getRetryQueue('game')).toEqual([{ key: '42', runs: 2, lastRunAt: 100, lastError: 'old error', errorClass: null }])
		state.recordFailedRun('game', '42', 200, 'new error', 'systemic')
		expect(state.getRetryQueue('game')[0]).toMatchObject({ runs: 3, errorClass: 'systemic' })
	})
})

function range(n: number) {
	return Array.from({ length: n }, (_, i) => i + 1)
}

describe('checkpoints and the run budget', () => {
	let dbPath: string
	let state: StateManager

	beforeEach(() => {
		dbPath = join(tmpdir(), `sync-test-${Date.now()}-${Math.random().toString(36).slice(2)}.sqlite`)
		state = new StateManager(dbPath)
		state.setLastSyncAt('game', PREVIOUS_CURSOR)
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 86400) * 1000)
		vi.spyOn(console, 'log').mockImplementation(() => {})
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		vi.spyOn(console, 'error').mockImplementation(() => {})
	})

	afterEach(() => {
		vi.restoreAllMocks()
		state.close()
		for (const suffix of ['', '-wal', '-shm']) {
			const file = dbPath + suffix
			if (existsSync(file)) unlinkSync(file)
		}
	})

	/** IGDB returning each page of ids in turn, page i checkpointing at the cursor + i + 1; `killAt` throws instead of that page. */
	function pagedIgdb(pages: number[][], killAt?: number): IGDBClient {
		return {
			async *changedSince(_endpoint: string, _fields: string, since: number) {
				for (const [i, ids] of pages.entries()) {
					if (i === killAt) throw new Error('killed')
					yield { items: ids.map((id) => ({ id })), offset: i * 10, checkpoint: since + i + 1 }
				}
			},
			async *paginate(_endpoint: string, _fields: string, _offset: number, where: string) {
				const ids = /^where id = \(([\d,]+)\);$/.exec(where)?.[1]?.split(',').map(Number) ?? []
				yield { items: ids.map((id) => ({ id })), offset: 0 }
			},
		} as unknown as IGDBClient
	}

	function writingClient(fail: (id: number) => Error | null): ContributionClient {
		return contributionClient(async (params) => {
			const err = fail(Number((params.changes as { name: string }).name.split(' ')[1]))
			if (err) throw err
			return { uri: 'at://x/c/1' }
		})
	}

	function config(client: ContributionClient, extra: Partial<SyncEntityConfig<{ id: number }>> = {}): SyncEntityConfig<{ id: number }> {
		return {
			entityType: 'game',
			igdbEndpoint: 'games',
			igdbFields: 'fields name;',
			collection: 'games.gamesgamesgamesgames.game',
			contributionClient: client,
			mapRecord: async (item) => ({ name: `Game ${item.id}`, applicationType: 'game' }),
			...extra,
		}
	}

	const ok = () => writingClient(() => null)
	const lua500 = (id: number) => new ContributionRequestError('createContribution', 500, `script error for game ${id}`)

	test('a run that dies partway leaves the cursor at the last page it finished', async () => {
		await expect(syncEntityType(config(ok()), pagedIgdb([[1, 2], [3, 4], [5, 6]], 2), {} as AtprotoClient, state)).rejects.toThrow('killed')
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR + 2)
	})

	test('a failure on a finished page waits in the retry queue, uncharged, when the run dies', async () => {
		const client = writingClient((id) => (id === 2 ? lua500(id) : null))
		await expect(syncEntityType(config(client), pagedIgdb([[1, 2], [3, 4], [5, 6]], 2), {} as AtprotoClient, state)).rejects.toThrow('killed')
		expect(state.getRetryQueue('game').map((e) => [e.key, e.runs])).toEqual([['2', 0]])
	})

	test('a run that finishes charges a failure from a checkpointed page once', async () => {
		const client = writingClient((id) => (id === 2 ? lua500(id) : null))
		const r = await syncEntityType(config(client), pagedIgdb([[1, 2], [3, 4]]), {} as AtprotoClient, state)
		expect(r.cursorAdvanced).toBe(true)
		expect(state.getFailureStreak('game', '2')).toBe(1)
	})

	test('once the breaker trips, the cursor stays at the page before it', async () => {
		const failing = new Set([11, 12, 13, 14, 15, 16, 17, 18, 19, 20])
		const client = writingClient((id) => (failing.has(id) ? lua500(id) : null))
		const r = await syncEntityType(config(client), pagedIgdb([[1, 2], [11, 12, 13, 14, 15, 16, 17, 18, 19, 20], [3, 4]]), {} as AtprotoClient, state)
		expect(r.cursorAdvanced).toBe(false)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR + 1)
	})

	test('a breaker trip early in the run skips checkpoints only until the failures are a small share again', async () => {
		const shapes = ['alpha', 'bravo', 'charlie', 'delta', 'echo']
		const client = writingClient((id) => (id <= 5 ? new ContributionRequestError('createContribution', 500, `${shapes[id - 1]} broke`) : null))
		const later = Array.from({ length: 30 }, (_, i) => 100 + i)
		await expect(syncEntityType(config(client), pagedIgdb([[1, 2, 3, 4, 5], later, [6]], 2), {} as AtprotoClient, state)).rejects.toThrow('killed')
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR + 2)
		expect(state.getRetryQueue('game').map((e) => [e.key, e.runs])).toEqual([['1', 0], ['2', 0], ['3', 0], ['4', 0], ['5', 0]])
	})

	test('a checkpoint past the start of the run is capped at it', async () => {
		const startedAt = PREVIOUS_CURSOR + 86400
		const igdb = {
			async *changedSince() {
				yield { items: [{ id: 1 }], offset: 0, checkpoint: startedAt + 3600 }
				throw new Error('killed')
			},
		} as unknown as IGDBClient
		await expect(syncEntityType(config(ok()), igdb, {} as AtprotoClient, state)).rejects.toThrow('killed')
		expect(state.getLastSyncAt('game')).toBe(startedAt)
	})

	test('a stale cursor alerts, unless the budget stopped the pass before its first batch', async () => {
		const spent = new RunBudget(Number.MAX_SAFE_INTEGER, 1)
		spent.spend(1)
		vi.spyOn(Date, 'now').mockReturnValue((PREVIOUS_CURSOR + 10 * 86400) * 1000)
		const skipped = await syncEntityType(config(ok(), { budget: spent }), pagedIgdb([[1, 2]]), {} as AtprotoClient, state)
		expect(skipped.stopped).toBe(BudgetStop.Writes)
		expect(skipped.cursorAlert).toBe(false)

		const budget = new RunBudget(Number.MAX_SAFE_INTEGER, 2)
		const partial = await syncEntityType(config(ok(), { budget }), pagedIgdb([[1, 2], [3, 4]]), {} as AtprotoClient, state)
		expect(partial.stopped).toBe(BudgetStop.Writes)
		expect(partial.cursorAlert).toBe(true)
		expect(needsAttention(partial)).toBe(true)
	})

	const sameError = (id: number) => new ContributionRequestError('createContribution', 500, `script error for game ${id}`)
	const tenFailing = [11, 12, 13, 14, 15, 16, 17, 18, 19, 20]

	test('a stuck breaker keeps checkpointing past a tripped page', async () => {
		state.setMeta('breaker_trips_game', '3')
		const client = writingClient((id) => (tenFailing.includes(id) ? sameError(id) : null))
		await expect(syncEntityType(config(client), pagedIgdb([tenFailing, [1, 2], [3]], 2), {} as AtprotoClient, state)).rejects.toThrow('killed')
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR + 2)
		expect(state.getRetryQueue('game').map((e) => e.runs)).toEqual(Array(10).fill(0))
	})

	test('the walk stops once the breaker trips on three pages in a row', async () => {
		const client = writingClient((id) => (tenFailing.includes(id) ? sameError(id) : null))
		const r = await syncEntityType(config(client), pagedIgdb([tenFailing, [1], [2], [3], [4]]), {} as AtprotoClient, state)
		expect(client.createContribution).toHaveBeenCalledTimes(12)
		expect(r.systemic).toBeGreaterThan(0)
		expect(r.cursorAdvanced).toBe(false)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR)
	})

	test('a budget stop after a trip still advances the cursor through the stuck escape', async () => {
		state.setMeta('breaker_trips_game', '3')
		const budget = new RunBudget(Number.MAX_SAFE_INTEGER, 12)
		const client = writingClient((id) => (tenFailing.includes(id) ? sameError(id) : null))
		const r = await syncEntityType(config(client, { budget }), pagedIgdb([tenFailing, [1, 2], [3, 4]]), {} as AtprotoClient, state)
		expect(r.stopped).toBe(BudgetStop.Writes)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR + 2)
		expect(state.getFailureStreak('game', '11')).toBe(1)
		expect(state.getMetaNumber('breaker_trips_game')).toBe(4)
	})

	const gateway = (id: number) => new ContributionRequestError('createContribution', 503, `Service Unavailable for game ${id}`)

	test('an outage still blocks checkpoints while the breaker is stuck', async () => {
		state.setMeta('breaker_trips_game', '3')
		const client = writingClient((id) => (tenFailing.includes(id) ? gateway(id) : null))
		await expect(syncEntityType(config(client), pagedIgdb([tenFailing, [1, 2], [3]], 2), {} as AtprotoClient, state)).rejects.toThrow('killed')
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR)
	})

	test('ten identical gateway errors hold the cursor however many good writes came first', async () => {
		const good = Array.from({ length: 300 }, (_, i) => 1000 + i)
		const client = writingClient((id) => (tenFailing.includes(id) ? gateway(id) : null))
		await expect(syncEntityType(config(client), pagedIgdb([good, tenFailing, [1]], 2), {} as AtprotoClient, state)).rejects.toThrow('killed')
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR + 1)
	})

	test('the count of tripped pages starts over once a trip clears', async () => {
		const words = ['alpha', 'bravo', 'charlie', 'delta', 'echo', 'foxtrot', 'golf', 'hotel', 'india', 'juliet']
		const failing = new Map([...[1, 2, 3, 4, 5, 41, 42, 43, 44, 45].entries()].map(([i, id]) => [id, words[i]!]))
		const client = writingClient((id) => (failing.has(id) ? new ContributionRequestError('createContribution', 500, `${failing.get(id)} broke`) : null))
		const recovered = Array.from({ length: 30 }, (_, i) => 100 + i)
		const r = await syncEntityType(config(client, { breakerStopPages: 2 }), pagedIgdb([[1, 2, 3, 4, 5], recovered, [41, 42, 43, 44, 45], [6], [7]]), {} as AtprotoClient, state)
		expect(client.createContribution).toHaveBeenCalledTimes(41)
		expect(r.cursorAdvanced).toBe(false)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR + 2)
	})

	test('SYNC_BREAKER_SAME_ERROR_RATIO=0 turns the same-error ratio off', async () => {
		vi.stubEnv('SYNC_BREAKER_SAME_ERROR_RATIO', '0')
		try {
			const good = Array.from({ length: 300 }, (_, i) => 1000 + i)
			const client = writingClient((id) => (tenFailing.includes(id) ? sameError(id) : null))
			const r = await syncEntityType(config(client), pagedIgdb([good, tenFailing]), {} as AtprotoClient, state)
			expect(r.systemic).toBeGreaterThan(0)
			expect(r.cursorAdvanced).toBe(false)
		} finally {
			vi.unstubAllEnvs()
		}
	})

	test('when the breaker stop and the budget land on the same page, the breaker stop wins', async () => {
		const budget = new RunBudget(Number.MAX_SAFE_INTEGER, 12)
		const client = writingClient((id) => (tenFailing.includes(id) ? sameError(id) : null))
		const r = await syncEntityType(config(client, { budget }), pagedIgdb([tenFailing, [1], [2], [3]]), {} as AtprotoClient, state)
		expect(client.createContribution).toHaveBeenCalledTimes(12)
		expect(r.stopped).toBeUndefined()
		expect(r.systemic).toBeGreaterThan(0)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR)
	})

	test('the budget stops the pass between pages; the cursor stays at the last checkpoint and nothing alerts', async () => {
		const budget = new RunBudget(Number.MAX_SAFE_INTEGER, 4)
		const client = ok()
		const r = await syncWithRetryQueue(config(client, { budget }), pagedIgdb([[1, 2], [3, 4], [5, 6]]), {} as AtprotoClient, state)
		expect(r.result.stopped).toBe(BudgetStop.Writes)
		expect(r.retry).toBeUndefined()
		expect(client.createContribution).toHaveBeenCalledTimes(4)
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR + 2)
		expect(needsAttention(r.result)).toBe(false)
	})

	test('a budget that runs out during the retry pass keeps the untried ids queued', async () => {
		state.recordFailedRun('game', '7', PREVIOUS_CURSOR, 'earlier', 'entity')
		const budget = new RunBudget(Number.MAX_SAFE_INTEGER, 2)
		const r = await syncWithRetryQueue(config(ok(), { budget }), pagedIgdb([[1, 2]]), {} as AtprotoClient, state)
		expect(r.result.cursorAdvanced).toBe(true)
		expect(r.retry?.stopped).toBe(BudgetStop.Writes)
		expect(state.getRetryQueue('game').map((e) => e.key)).toEqual(['7'])
	})

	test('a config sharing its cursor never checkpoints it', async () => {
		await expect(syncEntityType(config(ok(), { sharesCursor: true }), pagedIgdb([[1, 2], [3, 4]], 1), {} as AtprotoClient, state)).rejects.toThrow('killed')
		expect(state.getLastSyncAt('game')).toBe(PREVIOUS_CURSOR)
	})
})
