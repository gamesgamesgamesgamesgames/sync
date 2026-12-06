import { describe, expect, it } from 'vitest'
import { chunk, cleanMetacriticUrl, mapMetacritic, mapReviewSummary } from './reviews.js'

// Shapes copied from live GetItems / appdetails answers (Dec 2026).
const portal2 = {
	appid: 620,
	reviews: {
		summary_filtered: {
			review_count: 393800,
			percent_positive: 98,
			review_score: 9,
			review_score_label: 'Overwhelmingly Positive',
		},
		summary_language_specific: {
			review_count: 175400,
			percent_positive: 98,
			review_score: 9,
			review_score_label: 'Overwhelmingly Positive',
		},
	},
}

describe('mapReviewSummary', () => {
	it('maps the all-languages filtered summary', () => {
		expect(mapReviewSummary(portal2)).toEqual({
			steamId: '620',
			reviewScoreLabel: 'Overwhelmingly Positive',
			reviewScore: 9,
			reviewCount: 393800,
			percentPositive: 98,
		})
	})

	it('returns null without reviews', () => {
		expect(mapReviewSummary({ appid: 620 })).toBeNull()
		expect(mapReviewSummary({ appid: 620, reviews: {} })).toBeNull()
	})

	it('returns null for an unknown app', () => {
		// GetItems answers appid 0 and success 15 for an ID it doesn't know.
		expect(mapReviewSummary({ appid: 0, success: 15 } as never)).toBeNull()
	})

	it('returns null for zero reviews', () => {
		const item = { appid: 1, reviews: { summary_filtered: { ...portal2.reviews.summary_filtered, review_count: 0 } } }
		expect(mapReviewSummary(item)).toBeNull()
	})

	it('rejects out-of-range or malformed fields', () => {
		const bad = (patch: Record<string, unknown>) =>
			mapReviewSummary({ appid: 1, reviews: { summary_filtered: { ...portal2.reviews.summary_filtered, ...patch } } })
		expect(bad({ percent_positive: 101 })).toBeNull()
		expect(bad({ percent_positive: '98' })).toBeNull()
		expect(bad({ review_score: 0 })).toBeNull()
		expect(bad({ review_score_label: '  ' })).toBeNull()
		expect(bad({ review_count: 1.5 })).toBeNull()
		expect(bad({ review_count: 3, review_score_label: '3 user reviews' })).toBeNull()
	})
})

describe('cleanMetacriticUrl', () => {
	it('drops the ftag tracking query', () => {
		expect(cleanMetacriticUrl('https://www.metacritic.com/game/pc/portal-2?ftag=MCD-06-10aaa1f')).toBe(
			'https://www.metacritic.com/game/pc/portal-2',
		)
	})

	it('upgrades http to https', () => {
		expect(cleanMetacriticUrl('http://www.metacritic.com/game/pc/hades')).toBe('https://www.metacritic.com/game/pc/hades')
	})

	it('rejects other hosts and schemes', () => {
		expect(cleanMetacriticUrl('https://metacritic.com.evil.example/game')).toBeNull()
		expect(cleanMetacriticUrl('javascript:alert(1)')).toBeNull()
		expect(cleanMetacriticUrl('not a url')).toBeNull()
		expect(cleanMetacriticUrl(undefined)).toBeNull()
	})
})

describe('mapMetacritic', () => {
	it('maps a score and a clean URL', () => {
		expect(
			mapMetacritic('1145360', {
				metacritic: { score: 93, url: 'https://www.metacritic.com/game/pc/hades?ftag=MCD-06-10aaa1f' },
			}),
		).toEqual({ steamId: '1145360', score: 93, url: 'https://www.metacritic.com/game/pc/hades' })
	})

	it('means "no score" when Steam lists none', () => {
		expect(mapMetacritic('3527290', {})).toEqual({ steamId: '3527290' })
	})

	it('means "no score" for a bad score or URL', () => {
		expect(mapMetacritic('1', { metacritic: { score: 0, url: 'https://www.metacritic.com/game/x' } })).toEqual({ steamId: '1' })
		expect(mapMetacritic('1', { metacritic: { score: 80, url: 'https://example.com/x' } })).toEqual({ steamId: '1' })
	})
})

describe('chunk', () => {
	it('splits into fixed-size pieces', () => {
		expect(chunk([1, 2, 3, 4, 5], 2)).toEqual([[1, 2], [3, 4], [5]])
		expect(chunk([], 2)).toEqual([])
	})
})
