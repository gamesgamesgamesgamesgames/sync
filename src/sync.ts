/**
 * Nightly IGDB → atproto sync
 *
 * Incrementally syncs changes from IGDB to the PDS using
 * updated_at timestamps to fetch only modified entities.
 *
 * Usage:
 *   npx tsx src/sync.ts
 *   npx tsx src/sync.ts --igdb-ids <file>   # one-shot: just these games, one id per line
 *   npx tsx src/sync.ts --backfill-credits <file>   # one-shot: org credits for these games, one id per line
 *
 * Cron:
 *   0 4 * * * cd /root/igdb-scrape && npx tsx src/sync.ts >> sync.log 2>&1
 */

import 'dotenv/config'

import { timestampConsole } from './log-timestamps.js'
import { RunBudget } from './budget.js'
import { IGDBClient } from './igdb/client.js'
import { AtprotoClient } from './atproto/client.js'
import { StateManager } from './state.js'
import { AppStoreTitles } from './apple/app-store.js'
import {
	// mapPlatformFamily,
	mapPlatform,
	// mapEngine,
	mapCollection,
	mapFranchise,
	mapGame,
} from './atproto/mapping.js'
import { needsAttention, syncEntityType, syncWithRetryQueue, type SyncEntityConfig, type SyncResult, type SyncWithRetriesResult } from './pipeline/sync-entities.js'
import { ContributionClient } from './contributions/client.js'
import { syncNewCompanies } from './pipeline/sync-companies.js'
import { syncOrgCredits } from './pipeline/org-credits.js'
import { heldGamesReport, heldGamesToRecheck, trackHeldGames } from './held-games.js'
import { slugify } from './helpers.js'
import { MirroringBlobUploader, assertCatalogueAccount, restoreContributorBlobs } from './media.js'
import { assertStateForIgdbIds, igdbIdsArg, readIgdbIds, syncPasses } from './igdb-ids.js'
import type {
	// IGDBPlatformFamily,
	IGDBPlatform,
	// IGDBGameEngine,
	IGDBCollection,
	IGDBFranchise,
	IGDBGame,
} from './igdb/types.js'

timestampConsole()

async function main() {
	// Checked first, so a bad file fails before anything logs in.
	const idsFile = igdbIdsArg(process.argv.slice(2))
	const igdbIds = idsFile ? readIgdbIds(idsFile) : undefined
	const creditsFile = igdbIdsArg(process.argv.slice(2), '--backfill-credits')
	const creditIds = creditsFile ? readIgdbIds(creditsFile, '--backfill-credits') : undefined
	const passes = syncPasses(igdbIds, creditIds)
	const budget = igdbIds || creditIds ? undefined : RunBudget.fromEnv()

	const {
		TWITCH_CLIENT_ID,
		TWITCH_CLIENT_SECRET,
		ATPROTO_SERVICE,
		ATPROTO_IDENTIFIER,
		ATPROTO_PASSWORD,
		HAPPYVIEW_URL,
	} = process.env

	if (!TWITCH_CLIENT_ID || !TWITCH_CLIENT_SECRET) {
		throw new Error('Missing TWITCH_CLIENT_ID or TWITCH_CLIENT_SECRET in .env')
	}
	if (!ATPROTO_SERVICE || !ATPROTO_IDENTIFIER || !ATPROTO_PASSWORD) {
		throw new Error('Missing ATPROTO_SERVICE, ATPROTO_IDENTIFIER, or ATPROTO_PASSWORD in .env')
	}
	if (!HAPPYVIEW_URL) {
		throw new Error('Missing HAPPYVIEW_URL in .env')
	}

	const {
		IGDB_ATPROTO_DID,
		HAPPYVIEW_CLIENT_ID,
		HAPPYVIEW_CLIENT_KEY,
		HAPPYVIEW_CLIENT_SECRET,
	} = process.env

	if (!IGDB_ATPROTO_DID || !HAPPYVIEW_CLIENT_ID || !HAPPYVIEW_CLIENT_KEY || !HAPPYVIEW_CLIENT_SECRET) {
		throw new Error('Missing IGDB_ATPROTO_DID, HAPPYVIEW_CLIENT_ID, HAPPYVIEW_CLIENT_KEY, or HAPPYVIEW_CLIENT_SECRET in .env')
	}

	const igdb = new IGDBClient(TWITCH_CLIENT_ID, TWITCH_CLIENT_SECRET)
	await igdb.authenticate()

	const atproto = new AtprotoClient(ATPROTO_SERVICE)
	await atproto.login(ATPROTO_IDENTIFIER, ATPROTO_PASSWORD)

	const contributionClient = new ContributionClient({
		instanceUrl: HAPPYVIEW_URL,
		clientId: HAPPYVIEW_CLIENT_ID,
		clientKey: HAPPYVIEW_CLIENT_KEY,
		clientSecret: HAPPYVIEW_CLIENT_SECRET,
		// Raw records are read straight from the catalogue's PDS (and our own,
		// which restore() adds). No other repo is read.
		readableRepos: process.env.PENTARACT_DID ? [process.env.PENTARACT_DID] : [],
	})
	await contributionClient.restore(IGDB_ATPROTO_DID)

	const state = new StateManager()
	if (igdbIds || creditIds) assertStateForIgdbIds(state)

	// Runs that need a human end with a non-zero exit, so systemd OnFailure
	// can alert on them.
	const attention: string[] = []
	const track = (name: string, result: SyncResult) => {
		if (needsAttention(result)) {
			attention.push(`${name}: ${result.aborted ?? (result.cursorAlert ? 'cursor is stale' : result.systemic > 0 ? `${result.systemic} systemic failure(s)` : `gave up on ${result.givenUp} entit${result.givenUp === 1 ? 'y' : 'ies'} after repeated failures; see failures in state`)}`)
		}
	}

	/** Track a pass and, when it ran, its retry-queue pass. */
	const trackWithRetries = (name: string, { result, retry }: SyncWithRetriesResult) => {
		track(name, result)
		if (retry) track(`${name} retry queue`, retry)
	}

	// Game media goes to the contributor's repo (for the contribution record)
	// and to the catalogue repo (for when auto-accept applies it).
	assertCatalogueAccount(atproto.getDid(), process.env.PENTARACT_DID)
	const blobUploader = new MirroringBlobUploader(contributionClient, atproto, state, contributionClient)
	const appStoreTitles = new AppStoreTitles(state)

	const shutdown = (signal: NodeJS.Signals, code: number) => {
		console.log(`[shutdown] ${signal}: closing state; the next run resumes from the last finished page`)
		state.close()
		process.exit(code)
	}
	process.on('SIGINT', () => shutdown('SIGINT', 130))
	process.on('SIGTERM', () => shutdown('SIGTERM', 143))

	console.log(igdbIds ? `=== IGDB → atproto Targeted Sync (${igdbIds.length} games from ${idsFile}) ===`
		: creditIds ? `=== IGDB → atproto Credits Backfill (${creditIds.length} games from ${creditsFile}) ===`
		: '=== IGDB → atproto Nightly Sync ===')
	console.log(`Started at ${new Date().toISOString()}`)
	console.log()

	// Sync in dependency order

	// // 1. Platform Families
	// const platformFamilyConfig: SyncEntityConfig<IGDBPlatformFamily> = {
	// 	entityType: 'platformFamily',
	// 	igdbEndpoint: 'platform_families',
	// 	igdbFields: 'fields name, slug, updated_at;',
	// 	collection: 'games.gamesgamesgamesgames.platformFamily',
	// 	mapRecord: async (item) => mapPlatformFamily(item),
	// }
	// await syncEntityType(platformFamilyConfig, igdb, atproto, state)

	// 2. Platforms
	const platformConfig: SyncEntityConfig<IGDBPlatform> = {
		entityType: 'platform',
		igdbEndpoint: 'platforms',
		igdbFields: [
			'fields name, abbreviation, alternative_name, category, generation,',
			'summary, slug, platform_family,',
			'platform_logo.image_id, platform_logo.width, platform_logo.height,',
			'versions.name, versions.summary, versions.cpu, versions.graphics,',
			'versions.memory, versions.storage, versions.connectivity,',
			'versions.os, versions.output, versions.resolutions,',
			'websites.type, websites.url, updated_at;',
		].join(' '),
		collection: 'games.gamesgamesgamesgames.platform',
		mapRecord: async (item) => mapPlatform(item, igdb, atproto, state),
		budget,
	}
	if (passes.has('platform')) trackWithRetries('platform', await syncWithRetryQueue(platformConfig, igdb, atproto, state))

	// // 3. Engines
	// const engineConfig: SyncEntityConfig<IGDBGameEngine> = {
	// 	entityType: 'engine',
	// 	igdbEndpoint: 'game_engines',
	// 	igdbFields: [
	// 		'fields name, description, slug, url,',
	// 		'logo.image_id, logo.width, logo.height,',
	// 		'platforms, companies, updated_at;',
	// 	].join(' '),
	// 	collection: 'games.gamesgamesgamesgames.engine',
	// 	mapRecord: async (item) => mapEngine(item, igdb, atproto, state),
	// }
	// await syncEntityType(engineConfig, igdb, atproto, state)

	// 4. Games
	// Each mapped game's IGDB game_type, for held_games.
	const gameTypes = new Map<string, string | undefined>()
	const gameConfig: SyncEntityConfig<IGDBGame> = {
		entityType: 'game',
		contributionClient,
		onContributionResult: trackHeldGames(state, (key) => gameTypes.get(key)),
		onMissingContributorBlobs: (imageIds) => imageIds.forEach((id) => state.clearBlobInContributor(id)),
		isImageMirrored: (imageId, cid) => state.isBlobMirrored(imageId, cid),
		restoreContributorBlobs: (refs) => restoreContributorBlobs(blobUploader, igdb, refs),
		onContributorBlobsReferenced: (refs) => state.markContributorBlobsReferenced(refs),
		igdbEndpoint: 'games',
		igdbFields: [
			'fields name, summary, storyline, slug, category, game_type.type,',
			'cover.image_id, cover.width, cover.height,',
			'screenshots.image_id, screenshots.width, screenshots.height,',
			'artworks.image_id, artworks.width, artworks.height,',
			'genres.name, genres.slug,',
			'themes.name, themes.slug,',
			'game_modes.name, game_modes.slug,',
			'player_perspectives.name, player_perspectives.slug,',
			'platforms,',
			'game_engines,',
			'release_dates.date, release_dates.human, release_dates.date_format,',
			'release_dates.platform, release_dates.release_region, release_dates.status.name,',
			'age_ratings.organization, age_ratings.rating, age_ratings.rating_category,',
			'age_ratings.rating_content_descriptions.description,',
			'alternative_names.name, alternative_names.comment,',
			'keywords.name,',
			'videos.video_id, videos.name,',
			'websites.type, websites.url,',
			'language_supports.language.name, language_supports.language_support_type.name,',
			'multiplayer_modes.*,',
			'parent_game, collections, franchises,',
			'involved_companies.company.id, involved_companies.company.name,',
			'involved_companies.developer, involved_companies.publisher,',
			'involved_companies.porting, involved_companies.supporting,',
			'first_release_date, updated_at;',
		].join(' '),
		collection: 'games.gamesgamesgamesgames.game',
		updateBatchSize: 10,
		concurrency: 20,
		getSlug: (item) => item.slug || slugify(item.name),
		happyviewUrl: HAPPYVIEW_URL,
		happyviewApiKey: process.env.HAPPYVIEW_API_KEY,
		startOffset: state.getLastSyncAt('game') ? 0 : state.getEntityCount('game'),
		igdbIds,
		budget,
		mapRecord: async (item) => {
			// For existing games, fetch the current record for media comparison
			const existingUri = state.getEntity('game', item.id)
			let existingMedia: Array<Record<string, unknown>> | undefined

			if (existingUri) {
				const rkey = existingUri.split('/').pop()!
				const existingRecord = await atproto.getRecord('games.gamesgamesgamesgames.game', rkey)
				if (existingRecord) {
					existingMedia = existingRecord.media as Array<Record<string, unknown>> | undefined
				}
			}

			gameTypes.set(String(item.id), typeof item.game_type === 'object' ? item.game_type?.type : undefined)
			const record = await mapGame(item, igdb, atproto, state, { existingMedia, blobUploader, appStoreTitles })
			// The credits step writes this game's org.credit records once its
			// catalogue game exists.
			if (passes.has('orgCredits') && item.involved_companies?.length) {
				state.enqueueCredits(item.id, item.involved_companies)
			}
			return record
		},
	}
	if (passes.has('game')) trackWithRetries('game', await syncWithRetryQueue(gameConfig, igdb, atproto, state))

	// New games held for an unmapped game_type whose type maps now. The
	// cursor has moved past them, so they're fetched by id.
	const recheck = passes.has('game') && !igdbIds ? heldGamesToRecheck(state.getHeldGames()) : []
	if (recheck.length > 0) {
		console.log(`[sync] game: re-checking ${recheck.length} held game(s) whose game_type maps now`)
		track('held game', await syncEntityType({ ...gameConfig, igdbIds: recheck }, igdb, atproto, state))
	}

	// 5. Collections (IGDB collections → type: "series") — after games so game URIs are available
	const collectionConfig: SyncEntityConfig<IGDBCollection> = {
		entityType: 'collection',
		igdbEndpoint: 'collections',
		igdbFields: 'fields name, slug, games, url, updated_at;',
		collection: 'games.gamesgamesgamesgames.collection',
		getStateKey: (item) => `c_${item.id}`,
		retryIdOf: (key) => (/^c_\d+$/.test(key) ? Number(key.slice(2)) : undefined),
		mapRecord: async (item) => mapCollection(item, state),
		budget,
	}
	if (passes.has('collection')) trackWithRetries('collection', await syncWithRetryQueue(collectionConfig, igdb, atproto, state))

	// 6. Franchises (IGDB franchises → type: "franchise")
	const franchiseConfig: SyncEntityConfig<IGDBFranchise> = {
		entityType: 'collection',
		igdbEndpoint: 'franchises',
		igdbFields: 'fields name, slug, games, url, updated_at;',
		collection: 'games.gamesgamesgamesgames.collection',
		getStateKey: (item) => `f_${item.id}`,
		retryIdOf: (key) => (/^f_\d+$/.test(key) ? Number(key.slice(2)) : undefined),
		mapRecord: async (item) => mapFranchise(item, state),
		budget,
		sharesCursor: true,
	}
	if (passes.has('franchise')) trackWithRetries('franchise', await syncWithRetryQueue(franchiseConfig, igdb, atproto, state))

	// 7. Sync new companies — create org profiles for any companies
	//    encountered in game updates that don't have profiles yet.
	if (passes.has('companies')) await syncNewCompanies(igdb, atproto, state, budget)

	// 8. Org credits for queued games whose catalogue game exists, after the
	//    company sync so new companies have profiles to point at. Capped per
	//    run to stay inside the catalogue PDS's write limits; what's left
	//    stays queued for the next run.
	if (passes.has('orgCredits')) {
		for (const id of creditIds ?? []) state.enqueueCredits(id, null)
		const credits = await syncOrgCredits(igdb, atproto, contributionClient, state, {
			maxGames: envNumber('SYNC_CREDIT_MAX_GAMES', creditIds ? Number.MAX_SAFE_INTEGER : 5000),
			maxWrites: envNumber('SYNC_CREDIT_MAX_WRITES', creditIds ? 20000 : 2000),
			maxAttempts: envNumber('SYNC_CREDIT_MAX_ATTEMPTS', 7),
			budget,
			breaker: {
				ratio: envNumber('SYNC_ENTITY_FAILURE_RATIO', 0.2),
				minFailures: envNumber('SYNC_BREAKER_MIN_FAILURES', 5),
				sameError: envNumber('SYNC_BREAKER_SAME_ERROR', 10),
				sameErrorRatio: 0,
			},
		})
		if (credits.aborted) attention.push(`org credits: ${credits.aborted}`)
	}

	// 9. Queue a sweep of our own pending contributions, so media deferrals
	//    and failed auto-accept jobs get retried once a night. Best effort: a
	//    failure here only needs attention, it loses nothing.
	if (passes.has('autoAcceptSweep')) {
		try {
			const sweep = await contributionClient.queueAutoAcceptSweep()
			if (ContributionClient.sweepLooksHung(sweep)) {
				console.error(`[contributions] [ALERT] Auto-accept sweep ${sweep.jobId} has been running since ${sweep.startedAt}; the job worker is probably stuck`)
				attention.push(`auto-accept sweep ${sweep.jobId} running since ${sweep.startedAt}`)
			} else {
				console.log(sweep.alreadyQueued
					? `[contributions] Auto-accept sweep ${sweep.jobId} is still pending or running; not queueing another`
					: `[contributions] Queued auto-accept sweep ${sweep.jobId}`)
			}
		} catch (err) {
			console.error('[contributions] Could not queue the auto-accept sweep:', (err as Error).message)
			attention.push(`auto-accept sweep: ${(err as Error).message}`)
		}
	}

	// Done
	console.log()
	const held = heldGamesReport(state.getHeldGames())
	if (held) {
		attention.push(held.attention)
		console.warn(`[sync] [ALERT] ${held.attention}. Once they map, the next run proposes them; to do it now, rerun with --igdb-ids and these ids:\n${held.rerun}`)
	}

	const stop = budget?.stop()
	if (stop) {
		console.warn(`[sync] The run budget ${budget!.describe(stop)} after ${budget!.spent} writes; the next run picks up where this one stopped`)
	}

	console.log('=== Sync complete! ===')
	console.log(`Finished at ${new Date().toISOString()}`)

	state.close()

	if (attention.length > 0) {
		console.error(`[sync] [ALERT] This run needs attention: ${attention.join('; ')}`)
		process.exitCode = 1
	}
}

function envNumber(name: string, fallback: number): number {
	const value = Number(process.env[name])
	return Number.isFinite(value) && value > 0 ? value : fallback
}

main().catch((err) => {
	console.error('Fatal error:', err)
	process.exit(1)
})
