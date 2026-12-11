/** How much one nightly run may do. Checked between batches, so a run can go over by one batch. */

export enum BudgetStop {
	Runtime = 'runtime',
	Writes = 'writes',
}

export const DEFAULT_MAX_RUNTIME_MINUTES = 360
export const DEFAULT_MAX_WRITES = 10_000

export class RunBudget {
	private writes = 0

	constructor(
		private readonly deadline: number,
		private readonly maxWrites: number,
		private readonly now: () => number = Date.now,
	) {}

	static fromEnv(now: () => number = Date.now): RunBudget {
		const minutes = envNumber('SYNC_MAX_RUNTIME_MINUTES', DEFAULT_MAX_RUNTIME_MINUTES)
		return new RunBudget(now() + minutes * 60_000, envNumber('SYNC_MAX_WRITES', DEFAULT_MAX_WRITES), now)
	}

	spend(writes: number): void {
		this.writes += writes
	}

	get spent(): number {
		return this.writes
	}

	outOfTime(): boolean {
		return this.now() >= this.deadline
	}

	stop(): BudgetStop | undefined {
		if (this.outOfTime()) return BudgetStop.Runtime
		if (this.writes >= this.maxWrites) return BudgetStop.Writes
		return undefined
	}

	describe(stop: BudgetStop): string {
		return stop === BudgetStop.Runtime
			? `ran out of time (deadline ${new Date(this.deadline).toISOString()})`
			: `reached ${this.maxWrites} writes`
	}
}

function envNumber(name: string, fallback: number): number {
	const value = Number(process.env[name])
	return Number.isFinite(value) && value > 0 ? value : fallback
}
