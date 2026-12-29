import { afterEach, describe, expect, test, vi } from 'vitest'
import {
	APP_STORE_BATCH_SIZE,
	APP_STORE_TITLE_TTL_MS,
	AppStoreTitles,
	appStoreId,
	type AppStoreTitleCache,
	type CachedAppStoreTitle,
} from './app-store.js'
import { titleWebsites } from '../atproto/mapping.js'
import type { Website } from '../igdb/types.js'

const BALATRO_PLUS = 'https://apps.apple.com/us/app/balatro/id6502451661'
const BALATRO = 'https://apps.apple.com/app/id6502453075'

class MemoryCache implements AppStoreTitleCache {
	readonly entries = new Map<string, CachedAppStoreTitle>()

	getAppStoreTitle(appId: string): CachedAppStoreTitle | undefined {
		return this.entries.get(appId)
	}

	setAppStoreTitle(appId: string, title: string | null, checkedAt: number): void {
		this.entries.set(appId, { title, checkedAt })
	}
}

function lookupResponse(results: Array<{ trackId: number; trackName: string }>): Response {
	return new Response(JSON.stringify({ resultCount: results.length, results }), { status: 200 })
}

function setup(fetch: typeof globalThis.fetch, cache = new MemoryCache(), now = () => 1_000_000) {
	const sleep = vi.fn(async (_ms: number) => {})
	const titles = new AppStoreTitles(cache, { fetch, now, sleep })
	return { titles, cache, sleep }
}

afterEach(() => { vi.restoreAllMocks() })

describe('appStoreId', () => {
	test('reads the id from App Store URLs, with or without a region or slug', () => {
		expect(appStoreId(BALATRO_PLUS)).toBe('6502451661')
		expect(appStoreId(BALATRO)).toBe('6502453075')
		expect(appStoreId('https://itunes.apple.com/gb/app/some-game/id123456?mt=8')).toBe('123456')
	})

	test('ignores other hosts and malformed URLs', () => {
		expect(appStoreId('https://play.google.com/store/apps/details?id=com.example')).toBeUndefined()
		expect(appStoreId('https://example.com/app/id123456')).toBeUndefined()
		expect(appStoreId('not a url')).toBeUndefined()
	})
})

describe('AppStoreTitles', () => {
	test('concurrent lookups share one batched request', async () => {
		const fetch = vi.fn(async () => lookupResponse([
			{ trackId: 6502451661, trackName: 'Balatro+' },
			{ trackId: 6502453075, trackName: 'Balatro' },
		]))
		const { titles } = setup(fetch)

		await expect(Promise.all([titles.title(BALATRO_PLUS), titles.title(BALATRO)])).resolves.toEqual(['Balatro+', 'Balatro'])
		expect(fetch).toHaveBeenCalledTimes(1)
		expect(fetch).toHaveBeenCalledWith('https://itunes.apple.com/lookup?id=6502451661,6502453075&entity=software')
	})

	test('splits large batches and waits between requests', async () => {
		const fetch = vi.fn(async () => lookupResponse([]))
		const { titles, sleep } = setup(fetch)
		const urls = Array.from({ length: APP_STORE_BATCH_SIZE + 1 }, (_, i) => `https://apps.apple.com/app/id${i + 1}`)

		await Promise.all(urls.map((url) => titles.title(url)))

		expect(fetch).toHaveBeenCalledTimes(2)
		expect(sleep.mock.calls.map(([ms]) => ms)).toEqual([0, 3_000])
	})

	test('a fresh cached title needs no request, and a cached miss stays a miss', async () => {
		const fetch = vi.fn(async () => lookupResponse([]))
		const cache = new MemoryCache()
		cache.setAppStoreTitle('6502451661', 'Balatro+', 1_000_000)
		cache.setAppStoreTitle('6502453075', null, 1_000_000)
		const { titles } = setup(fetch, cache)

		await expect(titles.title(BALATRO_PLUS)).resolves.toBe('Balatro+')
		await expect(titles.title(BALATRO)).resolves.toBeUndefined()
		expect(fetch).not.toHaveBeenCalled()
	})

	test('a stale title is looked up again, and a miss is cached as one', async () => {
		const fetch = vi.fn(async () => lookupResponse([{ trackId: 6502451661, trackName: 'Balatro+ (renamed)' }]))
		const cache = new MemoryCache()
		const now = 1_000_000 + APP_STORE_TITLE_TTL_MS
		cache.setAppStoreTitle('6502451661', 'Balatro+', 1_000_000)
		const { titles } = setup(fetch, cache, () => now)

		await expect(Promise.all([titles.title(BALATRO_PLUS), titles.title(BALATRO)])).resolves.toEqual(['Balatro+ (renamed)', undefined])
		expect(cache.getAppStoreTitle('6502451661')).toEqual({ title: 'Balatro+ (renamed)', checkedAt: now })
		expect(cache.getAppStoreTitle('6502453075')).toEqual({ title: null, checkedAt: now })
	})

	test('a failed lookup keeps the cached title and caches nothing', async () => {
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		const fetch = vi.fn(async () => new Response('busy', { status: 503 }))
		const cache = new MemoryCache()
		cache.setAppStoreTitle('6502451661', 'Balatro+', 0)
		const { titles } = setup(fetch, cache, () => APP_STORE_TITLE_TTL_MS)

		await expect(Promise.all([titles.title(BALATRO_PLUS), titles.title(BALATRO)])).resolves.toEqual(['Balatro+', undefined])
		expect(cache.getAppStoreTitle('6502451661')).toEqual({ title: 'Balatro+', checkedAt: 0 })
		expect(cache.getAppStoreTitle('6502453075')).toBeUndefined()
	})

	test('a network error is not fatal', async () => {
		vi.spyOn(console, 'warn').mockImplementation(() => {})
		const { titles } = setup(vi.fn(async () => { throw new Error('ECONNRESET') }))

		await expect(titles.title(BALATRO)).resolves.toBeUndefined()
	})

	test('titles longer than the lexicon allows are left out', async () => {
		const fetch = vi.fn(async () => lookupResponse([{ trackId: 6502453075, trackName: 'B'.repeat(65) }]))
		const { titles } = setup(fetch)

		await expect(titles.title(BALATRO)).resolves.toBeUndefined()
	})
})

describe('titleWebsites', () => {
	test('titles App Store links only', async () => {
		const fetch = vi.fn(async () => lookupResponse([
			{ trackId: 6502451661, trackName: 'Balatro+' },
			{ trackId: 6502453075, trackName: 'Balatro' },
		]))
		const { titles } = setup(fetch)
		const websites: Website[] = [
			{ url: 'https://www.playbalatro.com', type: 'official' },
			{ url: BALATRO_PLUS, type: 'appleAppStore' },
			{ url: BALATRO, type: 'appleAppStore' },
			{ url: 'https://play.google.com/store/apps/details?id=com.playstack.balatro.android', type: 'googlePlay' },
		]

		await expect(titleWebsites(websites, titles)).resolves.toEqual([
			{ url: 'https://www.playbalatro.com', type: 'official' },
			{ url: BALATRO_PLUS, type: 'appleAppStore', title: 'Balatro+' },
			{ url: BALATRO, type: 'appleAppStore', title: 'Balatro' },
			{ url: 'https://play.google.com/store/apps/details?id=com.playstack.balatro.android', type: 'googlePlay' },
		])
	})

	test('an App Store link with no title gets no title field', async () => {
		const { titles } = setup(vi.fn(async () => lookupResponse([])))

		await expect(titleWebsites([{ url: BALATRO, type: 'appleAppStore' }], titles)).resolves.toEqual([
			{ url: BALATRO, type: 'appleAppStore' },
		])
	})

	test('without a title source the websites pass through', async () => {
		const websites: Website[] = [{ url: BALATRO, type: 'appleAppStore' }]
		await expect(titleWebsites(websites)).resolves.toBe(websites)
	})
})
