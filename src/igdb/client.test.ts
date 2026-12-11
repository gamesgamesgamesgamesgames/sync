import { describe, test, expect, vi } from 'vitest'
import { IGDBClient, fetchWithRetry } from './client.js'

const res = (status: number, body = '[]', headers: Record<string, string> = {}) => new Response(body, { status, headers })

function sequence(...responses: Array<Response | Error>) {
	const queue = [...responses]
	return vi.fn(async () => {
		const next = queue.shift()
		if (!next) throw new Error('no more responses')
		if (next instanceof Error) throw next
		return next
	})
}

describe('fetchWithRetry (IGDB)', () => {
	test('retries a 504 and returns the success', async () => {
		const sleep = vi.fn(async () => {})
		const doFetch = sequence(res(504, '{"message": "Endpoint request timed out"}'), res(504), res(200, '[{"id":1}]'))
		const r = await fetchWithRetry('u', {}, { fetch: doFetch as unknown as typeof fetch, sleep })
		expect(r.status).toBe(200)
		expect(doFetch).toHaveBeenCalledTimes(3)
		expect(sleep.mock.calls.map((c) => (c as unknown[])[0])).toEqual([2000, 4000])
	})

	test('backoff doubles and is capped by maxDelayMs', async () => {
		const sleep = vi.fn(async () => {})
		const doFetch = sequence(res(502), res(503), res(504), res(500), res(200))
		await fetchWithRetry('u', {}, { fetch: doFetch as unknown as typeof fetch, sleep, baseDelayMs: 1000, maxDelayMs: 5000 })
		expect(sleep.mock.calls.map((c) => (c as unknown[])[0])).toEqual([1000, 2000, 4000, 5000])
	})

	test('honours Retry-After on a 429, capped by maxDelayMs', async () => {
		const sleep = vi.fn(async () => {})
		const doFetch = sequence(res(429, '', { 'Retry-After': '3' }), res(429, '', { 'Retry-After': '9999' }), res(200))
		await fetchWithRetry('u', {}, { fetch: doFetch as unknown as typeof fetch, sleep, maxDelayMs: 60_000 })
		expect(sleep.mock.calls.map((c) => (c as unknown[])[0])).toEqual([3000, 60_000])
	})

	test('gives up after maxRetries and returns the last response', async () => {
		const sleep = vi.fn(async () => {})
		const doFetch = vi.fn(async () => res(504))
		const r = await fetchWithRetry('u', {}, { fetch: doFetch as unknown as typeof fetch, sleep, maxRetries: 2 })
		expect(r.status).toBe(504)
		expect(doFetch).toHaveBeenCalledTimes(3)
		expect(sleep).toHaveBeenCalledTimes(2)
	})

	test('a 429 on the last attempt is returned, not thrown away', async () => {
		const sleep = vi.fn(async () => {})
		const doFetch = vi.fn(async () => res(429))
		const r = await fetchWithRetry('u', {}, { fetch: doFetch as unknown as typeof fetch, sleep, maxRetries: 1 })
		expect(r.status).toBe(429)
	})

	test('retries network errors, then rethrows the last one', async () => {
		const sleep = vi.fn(async () => {})
		const doFetch = sequence(new TypeError('fetch failed'), new TypeError('fetch failed'))
		await expect(fetchWithRetry('u', {}, { fetch: doFetch as unknown as typeof fetch, sleep, maxRetries: 1 })).rejects.toThrow('fetch failed')
		expect(sleep).toHaveBeenCalledTimes(1)
	})

	test('does not retry a 400', async () => {
		const sleep = vi.fn(async () => {})
		const doFetch = vi.fn(async () => res(400))
		const r = await fetchWithRetry('u', {}, { fetch: doFetch as unknown as typeof fetch, sleep })
		expect(r.status).toBe(400)
		expect(doFetch).toHaveBeenCalledTimes(1)
		expect(sleep).not.toHaveBeenCalled()
	})

	test('the default worst case stays bounded (about two minutes)', async () => {
		const sleep = vi.fn(async () => {})
		const doFetch = vi.fn(async () => res(504))
		await fetchWithRetry('u', {}, { fetch: doFetch as unknown as typeof fetch, sleep })
		const total = sleep.mock.calls.reduce((n, c) => n + ((c as unknown[])[0] as number), 0)
		expect(doFetch).toHaveBeenCalledTimes(7)
		expect(total).toBe(2000 + 4000 + 8000 + 16000 + 32000 + 60000)
	})
})

describe('IGDBClient.query', () => {
	function client(doFetch: ReturnType<typeof vi.fn>) {
		const c = new IGDBClient('id', 'secret', { fetch: doFetch as unknown as typeof fetch, sleep: async () => {} })
		Object.assign(c as unknown as Record<string, unknown>, { accessToken: 'token', tokenExpiresAt: Date.now() + 3_600_000 })
		return c
	}

	test('a 504 from IGDB no longer ends the run', async () => {
		const doFetch = sequence(res(504, '{"message": "Endpoint request timed out"}'), res(200, '[{"id":7}]'))
		await expect(client(doFetch).query('games', 'fields id;')).resolves.toEqual([{ id: 7 }])
	})

	test('a 504 that outlasts the retries still throws with the status', async () => {
		const doFetch = vi.fn(async () => res(504, '{"message": "Endpoint request timed out"}'))
		await expect(client(doFetch).query('games', 'fields id;')).rejects.toThrow('IGDB games failed: 504')
	})
})

describe('IGDBClient.changedSince', () => {
	/** A client whose query() answers from `answer` and records each body. */
	function client(answer: (body: string) => Array<{ id: number; updated_at?: number }>) {
		const bodies: string[] = []
		const c = new IGDBClient('id', 'secret')
		c.query = (async (_endpoint: string, body: string) => {
			bodies.push(body)
			return answer(body)
		}) as IGDBClient['query']
		return { c, bodies }
	}

	const games = (from: number, count: number, updatedAt: (id: number) => number) =>
		Array.from({ length: count }, (_, i) => ({ id: from + i, updated_at: updatedAt(from + i) }))

	async function collect(c: IGDBClient, since: number) {
		const pages = []
		for await (const page of c.changedSince('games', 'fields name, updated_at;', since)) {
			pages.push({ ids: page.items.map((i) => i.id), offset: page.offset, checkpoint: page.checkpoint })
		}
		return pages
	}

	test('asks for changes oldest first, from offset 0, and checkpoints at the last updated_at', async () => {
		const all = games(1, 3, (id) => 100 + id)
		const { c, bodies } = client((body) => {
			if (body.includes('updated_at > 100;')) return all
			if (body.includes('updated_at = 103 & id > 0;')) return all.filter((g) => g.updated_at === 103)
			return []
		})
		expect(await collect(c, 100)).toEqual([{ ids: [1, 2, 3], offset: 0, checkpoint: 103 }])
		expect(bodies).toEqual([
			'fields name, updated_at; where updated_at > 100; sort updated_at asc; limit 500;',
			'fields name, updated_at; where updated_at = 103 & id > 0; sort id asc; limit 500;',
		])
	})

	test('walks entities tied on a full page\'s last updated_at by id, then carries on past them', async () => {
		const before = games(1, 300, () => 50)
		const tied = games(1000, 700, () => 60)
		const after = games(5000, 2, () => 70)
		const { c } = client((body) => {
			if (body.includes('updated_at > 10;')) return [...before, ...tied.slice(0, 200)]
			if (body.includes('updated_at = 60 & id > 0;')) return tied.slice(0, 500)
			if (body.includes('updated_at = 60 & id > 1499;')) return tied.slice(500)
			if (body.includes('updated_at > 60;')) return after
			if (body.includes('updated_at = 70 & id > 0;')) return after
			return []
		})
		const pages = await collect(c, 10)
		expect(pages.map((p) => [p.ids.length, p.offset, p.checkpoint])).toEqual([
			[800, 0, 59],
			[200, 800, 60],
			[2, 1000, 70],
		])
		expect(pages.flatMap((p) => p.ids)).toEqual([...before, ...tied, ...after].map((g) => g.id))
	})

	test('an entity without updated_at is an error, not a silent skip', async () => {
		const { c } = client(() => [{ id: 1 }])
		await expect(collect(c, 0)).rejects.toThrow('IGDB item 1 has no updated_at')
	})
})
