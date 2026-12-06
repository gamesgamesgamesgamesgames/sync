/**
 * Steam review and Metacritic enrichment (HAP-674). One-shot; meant to run
 * daily from a systemd timer, like steamspy-enrich.
 *
 * 1. Review summaries for every mapped Steam app, from GetItems
 *    (include_reviews), 100 apps per request, within the 20 req/min limiter.
 * 2. Metacritic scores for the apps checked longest ago, from appdetails
 *    (filters=metacritic), within the 35 req/min limiter. A daily slice of
 *    METACRITIC_DAILY_LIMIT apps, each re-checked at most every
 *    METACRITIC_REFRESH_DAYS days.
 *
 * Both go to the AppView through games.gamesgamesgamesgames.putSteamReviews,
 * which stores them outside the game records. Nothing here writes to a repo.
 *
 * Usage:
 *   npx tsx src/steam-reviews-enrich.ts
 *
 * Env: HAPPYVIEW_URL, HAPPYVIEW_API_KEY (admin), and optionally
 * METACRITIC_DAILY_LIMIT (default 2000), METACRITIC_REFRESH_DAYS (default 7).
 */

import 'dotenv/config'

import { StateManager } from './state.js'
import { SteamClient } from './steam/client.js'
import {
	chunk,
	mapMetacritic,
	mapReviewSummary,
	type SteamMetacritic,
	type SteamReviewSummary,
} from './steam/reviews.js'

const GET_ITEMS_BATCH = 100
const PUT_BATCH = 500
const DAY_MS = 24 * 60 * 60 * 1000

type PutEntry =
	| ({ kind: 'reviews' } & SteamReviewSummary)
	| ({ kind: 'metacritic' } & SteamMetacritic)

/** Build the putSteamReviews input items. Exported for tests. */
export function toPutItems(entries: PutEntry[]): Record<string, unknown>[] {
	return entries.map((entry) => {
		if (entry.kind === 'reviews') {
			return {
				steamId: entry.steamId,
				reviews: {
					scoreLabel: entry.reviewScoreLabel,
					score: entry.reviewScore,
					count: entry.reviewCount,
					percentPositive: entry.percentPositive,
				},
			}
		}
		// `metacritic: {}` clears a stored score; Steam no longer lists one.
		const metacritic: Record<string, unknown> = {}
		if (entry.score !== undefined) metacritic.score = entry.score
		if (entry.url !== undefined) metacritic.url = entry.url
		return { steamId: entry.steamId, metacritic }
	})
}

async function putSteamReviews(
	happyviewUrl: string,
	apiKey: string,
	entries: PutEntry[],
): Promise<number> {
	let upserted = 0
	for (const batch of chunk(entries, PUT_BATCH)) {
		const response = await fetch(`${happyviewUrl}/xrpc/games.gamesgamesgamesgames.putSteamReviews`, {
			method: 'POST',
			headers: {
				'Content-Type': 'application/json',
				Authorization: `Bearer ${apiKey}`,
			},
			body: JSON.stringify({ games: toPutItems(batch) }),
		})
		if (!response.ok) {
			throw new Error(`putSteamReviews returned ${response.status}: ${await response.text()}`)
		}
		const result = (await response.json()) as { upserted: number }
		upserted += result.upserted
	}
	return upserted
}

function positiveInt(raw: string | undefined, fallback: number): number {
	const n = Number(raw)
	return Number.isInteger(n) && n > 0 ? n : fallback
}

async function main() {
	const { HAPPYVIEW_URL, HAPPYVIEW_API_KEY } = process.env
	if (!HAPPYVIEW_URL || !HAPPYVIEW_API_KEY) {
		console.error('[steam-reviews] HAPPYVIEW_URL and HAPPYVIEW_API_KEY are required')
		process.exit(1)
	}
	const metacriticLimit = positiveInt(process.env.METACRITIC_DAILY_LIMIT, 2000)
	const refreshDays = positiveInt(process.env.METACRITIC_REFRESH_DAYS, 7)

	const state = new StateManager()
	const steam = new SteamClient()

	try {
		// 1. Review summaries
		const steamIds = state.listSteamIds()
		console.log(`[steam-reviews] Fetching review summaries for ${steamIds.length} Steam apps`)

		let reviewed = 0
		for (const ids of chunk(steamIds, GET_ITEMS_BATCH)) {
			try {
				const items = await steam.getItems(ids.map(Number), {
					includeBasicInfo: false,
					includeReviews: true,
				})
				const entries: PutEntry[] = []
				for (const item of items) {
					const summary = mapReviewSummary(item)
					if (summary) entries.push({ kind: 'reviews', ...summary })
				}
				reviewed += await putSteamReviews(HAPPYVIEW_URL, HAPPYVIEW_API_KEY, entries)
			} catch (err) {
				console.error(`[steam-reviews] Review batch starting at ${ids[0]} failed:`, (err as Error).message)
			}
		}
		console.log(`[steam-reviews] Upserted ${reviewed} review summaries`)

		// 2. Metacritic, a daily slice
		const due = state.getSteamIdsDueForMetacritic(metacriticLimit, Date.now() - refreshDays * DAY_MS)
		console.log(`[steam-reviews] Checking Metacritic for ${due.length} Steam apps`)

		let pending: PutEntry[] = []
		let checked: string[] = []
		let scored = 0
		const flush = async () => {
			if (pending.length === 0) return
			scored += await putSteamReviews(HAPPYVIEW_URL, HAPPYVIEW_API_KEY, pending)
			for (const id of checked) state.markMetacriticChecked(id)
			pending = []
			checked = []
		}

		for (const steamId of due) {
			try {
				const details = await steam.getAppMetacritic(Number(steamId))
				if (details) {
					pending.push({ kind: 'metacritic', ...mapMetacritic(steamId, details) })
				}
				// Unknown or failed apps count as checked, so they don't block the queue.
				checked.push(steamId)
				if (pending.length >= PUT_BATCH) await flush()
			} catch (err) {
				console.error(`[steam-reviews] Metacritic for Steam ${steamId} failed:`, (err as Error).message)
			}
		}
		await flush()
		console.log(`[steam-reviews] Upserted ${scored} Metacritic entries`)
	} finally {
		state.close()
	}
}

if (import.meta.url === `file://${process.argv[1]}`) {
	main().catch((err) => {
		console.error('[steam-reviews] Fatal error:', err)
		process.exit(1)
	})
}
