import { describe, expect, it } from 'vitest'
import { toPutItems } from './steam-reviews-enrich.js'

describe('toPutItems', () => {
	it('builds review and Metacritic items for putSteamReviews', () => {
		expect(
			toPutItems([
				{ kind: 'reviews', steamId: '620', reviewScoreLabel: 'Overwhelmingly Positive', reviewScore: 9, reviewCount: 393800, percentPositive: 98 },
				{ kind: 'metacritic', steamId: '620', score: 95, url: 'https://www.metacritic.com/game/pc/portal-2' },
				{ kind: 'metacritic', steamId: '3527290' },
			]),
		).toEqual([
			{ steamId: '620', reviews: { scoreLabel: 'Overwhelmingly Positive', score: 9, count: 393800, percentPositive: 98 } },
			{ steamId: '620', metacritic: { score: 95, url: 'https://www.metacritic.com/game/pc/portal-2' } },
			{ steamId: '3527290', metacritic: {} },
		])
	})
})
