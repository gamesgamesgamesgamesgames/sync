/**
 * A HappyView client for the admin-only AppView procedures (putPopularity,
 * putSteamReviews). HappyView refuses Bearer API keys on XRPC routes ("XRPC
 * routes do not accept Bearer auth"), so these jobs call as the sync account
 * over its stored DPoP session, like sync.ts and maintenance.ts do. The
 * account (IGDB_ATPROTO_DID) must be in the ADMIN_DIDS script variable.
 */

import { ContributionClient, ContributionRequestError } from './contributions/client.js'

const ENV_KEYS = [
	'HAPPYVIEW_URL',
	'HAPPYVIEW_CLIENT_ID',
	'HAPPYVIEW_CLIENT_KEY',
	'HAPPYVIEW_CLIENT_SECRET',
	'IGDB_ATPROTO_DID',
] as const

/** The env keys this client needs that are unset. Exported for tests. */
export function missingAdminEnv(env: NodeJS.ProcessEnv): string[] {
	return ENV_KEYS.filter((key) => !env[key])
}

/** Build the client and restore the sync account's session. */
export async function connectAdminClient(env: NodeJS.ProcessEnv = process.env): Promise<ContributionClient> {
	const missing = missingAdminEnv(env)
	if (missing.length > 0) {
		throw new Error(`Missing ${missing.join(', ')} in .env`)
	}
	const client = new ContributionClient({
		instanceUrl: env.HAPPYVIEW_URL!,
		clientId: env.HAPPYVIEW_CLIENT_ID!,
		clientKey: env.HAPPYVIEW_CLIENT_KEY!,
		clientSecret: env.HAPPYVIEW_CLIENT_SECRET!,
	})
	await client.restore(env.IGDB_ATPROTO_DID!)
	return client
}

/**
 * Whether HappyView refused the caller rather than the input: a 401 or 403, or
 * a Lua script's `error("unauthorized: ...")`. HappyView returns that as a 500
 * `script_error` (a 400 on older versions). Retrying the next batch can't
 * succeed, so callers should stop the run.
 */
export function isAuthFailure(err: unknown): boolean {
	if (!(err instanceof ContributionRequestError)) return false
	if (err.status === 401 || err.status === 403) return true
	return (err.status === 400 || err.status === 500) && /\bunauthori[sz]ed\b/i.test(err.message)
}
