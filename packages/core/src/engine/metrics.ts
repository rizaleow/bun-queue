/**
 * Metrics helpers. The driver stores per-bucket counts; these pure helpers
 * define the bucket size and summarize a series for dashboards/CLI.
 */
import type { MetricSeries } from '../shared/types.ts'

/** Default rolling bucket: one minute. */
export const METRIC_BUCKET_MS = 60_000

/** The bucket start time containing `now`. */
export function bucketFor(now: number, bucketMs = METRIC_BUCKET_MS): number {
  return Math.floor(now / bucketMs) * bucketMs
}

/** Total count across a series. */
export function totalCount(series: MetricSeries): number {
  return series.points.reduce((sum, [, count]) => sum + count, 0)
}
