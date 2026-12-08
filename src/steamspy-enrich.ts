import 'dotenv/config'

import type { ContributionClient } from './contributions/client.js'
import { connectAdminClient } from './happyview-admin.js'

const STEAMSPY_URL = 'https://steamspy.com/api.php?request=top100in2weeks'

type SteamSpyGame = {
	appid: number
	ccu: number
	[key: string]: unknown
}

async function fetchTopGames(): Promise<SteamSpyGame[]> {
	const response = await fetch(STEAMSPY_URL)
	if (!response.ok) {
		throw new Error(`SteamSpy API returned ${response.status}`)
	}
	// SteamSpy answers some outages with 200 and a plain-text message.
	const text = await response.text()
	let data: Record<string, SteamSpyGame>
	try {
		data = JSON.parse(text) as Record<string, SteamSpyGame>
	} catch {
		throw new Error(`SteamSpy API returned non-JSON: ${text.slice(0, 200)}`)
	}
	return Object.values(data)
}

async function upsertPopularity(client: ContributionClient, games: SteamSpyGame[]) {
	if (games.length === 0) return 0

	const result = await client.callProcedure<{ upserted: number }>('games.gamesgamesgamesgames.putPopularity', {
		games: games.map((g) => ({
			steamId: String(g.appid),
			ccu: g.ccu,
		})),
	})
	return result.upserted
}

async function main() {
	console.log('[steamspy-enrich] Starting SteamSpy enrichment run')

	// Authenticate first, so a missing session fails before any SteamSpy call.
	const client = await connectAdminClient()

	console.log('[steamspy-enrich] Fetching top games from SteamSpy...')
	const games = await fetchTopGames()
	console.log(`[steamspy-enrich] Got ${games.length} games, upserting via XRPC...`)

	const upserted = await upsertPopularity(client, games)
	console.log(`[steamspy-enrich] Done — upserted ${upserted} popularity entries`)
}

main().catch((err) => {
	console.error('[steamspy-enrich] Fatal error:', err)
	process.exit(1)
})
