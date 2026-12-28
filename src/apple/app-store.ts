const LOOKUP_URL = 'https://itunes.apple.com/lookup'
const APP_STORE_HOSTS = new Set(['apps.apple.com', 'itunes.apple.com'])

export const APP_STORE_BATCH_SIZE = 100
export const APP_STORE_MIN_INTERVAL_MS = 3_000
export const APP_STORE_TITLE_TTL_MS = 30 * 24 * 60 * 60 * 1000
export const MAX_TITLE_GRAPHEMES = 64

const segmenter = new Intl.Segmenter()

export interface CachedAppStoreTitle {
	title: string | null
	checkedAt: number
}

export interface AppStoreTitleCache {
	getAppStoreTitle(appId: string): CachedAppStoreTitle | undefined
	setAppStoreTitle(appId: string, title: string | null, checkedAt: number): void
}

export interface AppStoreTitlesOptions {
	fetch?: typeof fetch
	now?: () => number
	sleep?: (ms: number) => Promise<void>
	minIntervalMs?: number
	ttlMs?: number
}

interface LookupResponse {
	results?: Array<{ trackId?: number; trackName?: string }>
}

interface Waiter {
	appId: string
	resolve: (title: string | undefined) => void
}

/** The numeric app id in an App Store URL, or undefined for any other URL. */
export function appStoreId(url: string): string | undefined {
	let parsed: URL
	try {
		parsed = new URL(url)
	} catch {
		return undefined
	}
	if (!APP_STORE_HOSTS.has(parsed.hostname.toLowerCase())) return undefined
	return parsed.pathname.match(/\/id(\d+)(?:\/|$)/)?.[1]
}

function fitsTitle(title: string): boolean {
	let graphemes = 0
	for (const _ of segmenter.segment(title)) {
		if (++graphemes > MAX_TITLE_GRAPHEMES) return false
	}
	return true
}

/** Listing titles from Apple's public lookup API: batched, rate limited, cached, and never fatal. */
export class AppStoreTitles {
	private readonly cache: AppStoreTitleCache
	private readonly fetch: typeof fetch
	private readonly now: () => number
	private readonly sleep: (ms: number) => Promise<void>
	private readonly minIntervalMs: number
	private readonly ttlMs: number
	private queue: Waiter[] = []
	private flushing: Promise<void> | undefined
	private lastRequestAt = Number.NEGATIVE_INFINITY

	constructor(cache: AppStoreTitleCache, options: AppStoreTitlesOptions = {}) {
		this.cache = cache
		this.fetch = options.fetch ?? fetch
		this.now = options.now ?? Date.now
		this.sleep = options.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)))
		this.minIntervalMs = options.minIntervalMs ?? APP_STORE_MIN_INTERVAL_MS
		this.ttlMs = options.ttlMs ?? APP_STORE_TITLE_TTL_MS
	}

	/** The listing title for an App Store URL, or undefined when there's none. */
	async title(url: string): Promise<string | undefined> {
		const appId = appStoreId(url)
		if (!appId) return undefined

		const cached = this.cache.getAppStoreTitle(appId)
		if (cached && this.now() - cached.checkedAt < this.ttlMs) return cached.title ?? undefined

		return new Promise((resolve) => {
			this.queue.push({ appId, resolve })
			this.flushing ??= this.flush().finally(() => { this.flushing = undefined })
		})
	}

	private async flush(): Promise<void> {
		while (this.queue.length > 0) {
			const wait = this.lastRequestAt + this.minIntervalMs - this.now()
			await this.sleep(Math.max(wait, 0))

			const ids = [...new Set(this.queue.map((w) => w.appId))].slice(0, APP_STORE_BATCH_SIZE)
			const batch = new Set(ids)
			const waiters = this.queue.filter((w) => batch.has(w.appId))
			this.queue = this.queue.filter((w) => !batch.has(w.appId))

			this.lastRequestAt = this.now()
			const titles = await this.lookup(ids)

			for (const { appId, resolve } of waiters) {
				resolve(titles ? titles.get(appId) : this.cache.getAppStoreTitle(appId)?.title ?? undefined)
			}
		}
	}

	private async lookup(ids: string[]): Promise<Map<string, string> | undefined> {
		let body: LookupResponse
		try {
			const response = await this.fetch(`${LOOKUP_URL}?id=${ids.join(',')}&entity=software`)
			if (!response.ok) throw new Error(`HTTP ${response.status}`)
			body = (await response.json()) as LookupResponse
		} catch (err) {
			console.warn(`[app-store] Lookup of ${ids.length} app(s) failed, keeping cached titles:`, (err as Error).message)
			return undefined
		}

		const titles = new Map<string, string>()
		for (const result of body.results ?? []) {
			const title = result.trackName?.trim()
			if (result.trackId != null && title && fitsTitle(title)) titles.set(String(result.trackId), title)
		}

		const checkedAt = this.now()
		for (const id of ids) this.cache.setAppStoreTitle(id, titles.get(id) ?? null, checkedAt)
		return titles
	}
}
