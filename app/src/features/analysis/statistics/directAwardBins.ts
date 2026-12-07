export type DirectAwardBin = { lo: number; hi: number | null; count: number }

const BIN_WIDTH = 5_000
const TOP = 60_000

/** Match the yearly report: upper-inclusive €5,000 bands, then one open band. */
export function buildDirectAwardBins(amounts: readonly number[]): DirectAwardBin[] {
  const bins = Array.from({ length: TOP / BIN_WIDTH + 1 }, (_, index) => ({
    lo: index * BIN_WIDTH,
    hi: index * BIN_WIDTH < TOP ? (index + 1) * BIN_WIDTH : null,
    count: 0,
  }))

  for (const amount of amounts) {
    if (!Number.isFinite(amount)) continue
    const index = Math.max(0, Math.min(bins.length - 1, Math.ceil(amount / BIN_WIDTH) - 1))
    bins[index].count += 1
  }

  return bins
}
