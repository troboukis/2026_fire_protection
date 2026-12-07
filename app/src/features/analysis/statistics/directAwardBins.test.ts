import { describe, expect, it } from 'vitest'
import { buildDirectAwardBins } from './directAwardBins'

describe('direct-award bands matching the yearly report', () => {
  it('includes exact upper limits in the preceding band', () => {
    const bins = buildDirectAwardBins([5_000, 5_000.01, 25_000, 25_000.01, 30_000, 30_000.01, 60_000, 60_000.01])
    expect(bins.filter(bin => bin.count)).toEqual([
      { lo: 0, hi: 5_000, count: 1 },
      { lo: 5_000, hi: 10_000, count: 1 },
      { lo: 20_000, hi: 25_000, count: 1 },
      { lo: 25_000, hi: 30_000, count: 2 },
      { lo: 30_000, hi: 35_000, count: 1 },
      { lo: 55_000, hi: 60_000, count: 1 },
      { lo: 60_000, hi: null, count: 1 },
    ])
  })

  it('retains small values, zero and large outliers without changing the input', () => {
    const amounts = Object.freeze([0, 0.01, 99, 100, 1_000, 6_000_000, Number.NaN, Number.POSITIVE_INFINITY])
    const bins = buildDirectAwardBins(amounts)
    expect(bins[0]).toEqual({ lo: 0, hi: 5_000, count: 5 })
    expect(bins.at(-1)).toEqual({ lo: 60_000, hi: null, count: 1 })
    expect(bins.reduce((sum, bin) => sum + bin.count, 0)).toBe(6)
  })

  it('keeps all thirteen bands, including empty bands', () => {
    const bins = buildDirectAwardBins([])
    expect(bins).toHaveLength(13)
    expect(bins.every(bin => bin.count === 0)).toBe(true)
    expect(bins.at(-1)).toEqual({ lo: 60_000, hi: null, count: 0 })
  })
})
