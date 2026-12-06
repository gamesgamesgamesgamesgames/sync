/**
 * Steam review summaries and Metacritic scores, mapped into the entries that
 * games.gamesgamesgamesgames.putSteamReviews upserts on the AppView (HAP-674).
 *
 * The data never goes into game records: review counts change daily, and a
 * daily putRecord per Steam game would churn the catalogue repo.
 */

import type { SteamAppDetails, SteamStoreItem } from './client.js'

/** Review fields for one Steam app, from GetItems `reviews.summary_filtered`. */
export interface SteamReviewSummary {
	steamId: string
	/** Steam's label, e.g. "Very Positive". */
	reviewScoreLabel: string
	/** Steam's review score bucket, 1 (Overwhelmingly Negative) to 9. */
	reviewScore: number
	/** Total reviews, as Steam rounds them for display. */
	reviewCount: number
	/** Share of positive reviews, 0 to 100. */
	percentPositive: number
}

/**
 * Metacritic fields for one Steam app. `score` and `url` are absent when Steam
 * knows the app but lists no Metacritic score, which clears any stored score.
 */
export interface SteamMetacritic {
	steamId: string
	score?: number
	url?: string
}

interface SummaryFiltered {
	review_count?: unknown
	percent_positive?: unknown
	review_score?: unknown
	review_score_label?: unknown
}

function isInt(value: unknown, min: number, max: number): value is number {
	return typeof value === 'number' && Number.isInteger(value) && value >= min && value <= max
}

/**
 * Map a GetItems store item to a review summary, or null when Steam has no
 * usable summary (no reviews, unknown app, or an unexpected shape).
 *
 * `summary_filtered` is the all-languages summary with off-topic review
 * activity filtered out, the one the store page shows as "All Reviews".
 */
export function mapReviewSummary(item: SteamStoreItem): SteamReviewSummary | null {
	if (!isInt(item.appid, 1, Number.MAX_SAFE_INTEGER)) return null

	const reviews = item.reviews as { summary_filtered?: SummaryFiltered } | undefined
	const summary = reviews?.summary_filtered
	if (!summary) return null

	const { review_count, percent_positive, review_score, review_score_label } = summary
	if (!isInt(review_count, 1, Number.MAX_SAFE_INTEGER)) return null
	if (!isInt(percent_positive, 0, 100)) return null
	if (!isInt(review_score, 1, 9)) return null
	if (typeof review_score_label !== 'string' || review_score_label.trim() === '') return null
	// Under 10 reviews Steam gives no rating, only a label like "3 user reviews".
	if (/user reviews?$/i.test(review_score_label.trim())) return null

	return {
		steamId: String(item.appid),
		reviewScoreLabel: review_score_label.trim(),
		reviewScore: review_score,
		reviewCount: review_count,
		percentPositive: percent_positive,
	}
}

/**
 * Strip the tracking query Steam appends (`?ftag=MCD-...`) and accept only
 * https links to metacritic.com, so the page never links anywhere else.
 */
export function cleanMetacriticUrl(raw: unknown): string | null {
	if (typeof raw !== 'string') return null
	let url: URL
	try {
		url = new URL(raw)
	} catch {
		return null
	}
	if (url.protocol !== 'https:' && url.protocol !== 'http:') return null
	if (url.hostname !== 'metacritic.com' && url.hostname !== 'www.metacritic.com') return null
	url.protocol = 'https:'
	url.search = ''
	url.hash = ''
	return url.toString()
}

/**
 * Map appdetails (fetched with `filters=metacritic`) to Metacritic fields.
 * Steam answers `data: []` for an app without a score, so a missing or
 * malformed `metacritic` object means "no score".
 */
export function mapMetacritic(
	steamId: string,
	details: Pick<SteamAppDetails, 'metacritic'> | null | undefined,
): SteamMetacritic {
	const mc = details?.metacritic
	const url = cleanMetacriticUrl(mc?.url)
	if (mc && isInt(mc.score, 1, 100) && url) {
		return { steamId, score: mc.score, url }
	}
	return { steamId }
}

/** Split a list into chunks of at most `size`. */
export function chunk<T>(items: T[], size: number): T[][] {
	const out: T[][] = []
	for (let i = 0; i < items.length; i += size) {
		out.push(items.slice(i, i + size))
	}
	return out
}
