import { describe, expect, it } from 'vitest'
import { ContributionRequestError } from './contributions/client.js'
import { isAuthFailure, missingAdminEnv } from './happyview-admin.js'

describe('isAuthFailure', () => {
	it('treats 401 and 403 as refusing the caller', () => {
		expect(isAuthFailure(new ContributionRequestError('putSteamReviews', 401, '{"error":"XRPC routes do not accept Bearer auth."}'))).toBe(true)
		expect(isAuthFailure(new ContributionRequestError('putPopularity', 403, 'forbidden'))).toBe(true)
	})

	it('treats a Lua unauthorized error as refusing the caller', () => {
		expect(isAuthFailure(new ContributionRequestError('putSteamReviews', 400, '{"error":"unauthorized: only admins can update review data"}'))).toBe(true)
	})

	it('treats a Lua unauthorized error returned as a 500 script_error as refusing the caller', () => {
		const body = '{"error":"script_error","errorType":"runtime","line":null,"message":"runtime error: src/lua/execute.rs:497:64: unauthorized: only admins can update review data"}'
		expect(isAuthFailure(new ContributionRequestError('putSteamReviews', 500, body))).toBe(true)
	})

	it('leaves other failures to the per-batch handling', () => {
		expect(isAuthFailure(new ContributionRequestError('putSteamReviews', 400, '{"error":"InvalidRequest"}'))).toBe(false)
		expect(isAuthFailure(new ContributionRequestError('putSteamReviews', 502, '<!DOCTYPE html>'))).toBe(false)
		expect(isAuthFailure(new ContributionRequestError('putSteamReviews', 500, '{"error":"script_error","message":"runtime error: attempt to index a nil value"}'))).toBe(false)
		expect(isAuthFailure(new Error('unauthorized'))).toBe(false)
	})
})

describe('missingAdminEnv', () => {
	it('names the unset keys', () => {
		expect(missingAdminEnv({ HAPPYVIEW_URL: 'https://hv.test', HAPPYVIEW_CLIENT_ID: 'id' })).toEqual([
			'HAPPYVIEW_CLIENT_KEY',
			'HAPPYVIEW_CLIENT_SECRET',
			'IGDB_ATPROTO_DID',
		])
	})
})
