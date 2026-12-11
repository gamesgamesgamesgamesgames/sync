import { afterEach, describe, expect, test, vi } from 'vitest'
import { BudgetStop, DEFAULT_MAX_RUNTIME_MINUTES, DEFAULT_MAX_WRITES, RunBudget } from './budget.js'

describe('RunBudget', () => {
	afterEach(() => {
		vi.unstubAllEnvs()
	})

	test('stops once the deadline passes', () => {
		let now = 0
		const budget = new RunBudget(1000, 10, () => now)
		expect(budget.stop()).toBeUndefined()
		now = 1000
		expect(budget.stop()).toBe(BudgetStop.Runtime)
		expect(budget.outOfTime()).toBe(true)
	})

	test('stops once enough writes are spent', () => {
		const budget = new RunBudget(Number.MAX_SAFE_INTEGER, 10, () => 0)
		budget.spend(9)
		expect(budget.stop()).toBeUndefined()
		budget.spend(1)
		expect(budget.stop()).toBe(BudgetStop.Writes)
		expect(budget.outOfTime()).toBe(false)
	})

	test('reads its limits from the environment, with conservative defaults', () => {
		const defaults = RunBudget.fromEnv(() => 0)
		defaults.spend(DEFAULT_MAX_WRITES - 1)
		expect(defaults.stop()).toBeUndefined()
		defaults.spend(1)
		expect(defaults.stop()).toBe(BudgetStop.Writes)

		vi.stubEnv('SYNC_MAX_RUNTIME_MINUTES', '1')
		vi.stubEnv('SYNC_MAX_WRITES', '5')
		let now = 0
		const tuned = RunBudget.fromEnv(() => now)
		now = 59_999
		expect(tuned.stop()).toBeUndefined()
		now = 60_000
		expect(tuned.stop()).toBe(BudgetStop.Runtime)
		expect(DEFAULT_MAX_RUNTIME_MINUTES).toBe(360)
	})
})
