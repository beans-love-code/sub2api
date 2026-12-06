import { expectTypeOf } from 'vitest'

import type {
  BaiduNetdiskUploadJob,
  BaiduNetdiskUploadRetryResult,
} from '../baiduNetdisk'

type ExpectedUploadRetryResult =
  | {
    disposition: 'job_requeued'
    job: BaiduNetdiskUploadJob
    retired_job_id?: never
    requeued_item_ids?: never
  }
  | {
    disposition: 'requeued_for_replanning'
    job?: never
    retired_job_id: number
    requeued_item_ids: number[]
  }

type AssertFalse<Value extends false> = Value
type AssertTrue<Value extends true> = Value
type V2BatchJobWithoutItemIDIsAccepted = AssertTrue<
  Omit<BaiduNetdiskUploadJob, 'item_id'> extends BaiduNetdiskUploadJob ? true : false
>
type MissingJobIsRejected = AssertFalse<
  { disposition: 'job_requeued' } extends BaiduNetdiskUploadRetryResult ? true : false
>
type MixedRequeuedResultIsRejected = AssertFalse<
  { disposition: 'job_requeued'; job: BaiduNetdiskUploadJob; retired_job_id: 42 } extends BaiduNetdiskUploadRetryResult ? true : false
>
type ReplanningWithJobIsRejected = AssertFalse<
  { disposition: 'requeued_for_replanning'; job: BaiduNetdiskUploadJob; retired_job_id: 42; requeued_item_ids: [33] } extends BaiduNetdiskUploadRetryResult ? true : false
>

expectTypeOf<BaiduNetdiskUploadRetryResult>().toEqualTypeOf<ExpectedUploadRetryResult>()

declare const job: BaiduNetdiskUploadJob

// @ts-expect-error job_requeued must always include the live job.
const missingJob: BaiduNetdiskUploadRetryResult = { disposition: 'job_requeued' }
// @ts-expect-error job_requeued cannot carry replanning metadata.
const mixedRequeuedResult: BaiduNetdiskUploadRetryResult = { disposition: 'job_requeued', job, retired_job_id: 42 }
// @ts-expect-error requeued_for_replanning cannot expose a retired ghost job.
const replanningWithJob: BaiduNetdiskUploadRetryResult = { disposition: 'requeued_for_replanning', job, retired_job_id: 42, requeued_item_ids: [33] }

void missingJob
void mixedRequeuedResult
void replanningWithJob
expectTypeOf<MissingJobIsRejected>().toEqualTypeOf<false>()
expectTypeOf<MixedRequeuedResultIsRejected>().toEqualTypeOf<false>()
expectTypeOf<ReplanningWithJobIsRejected>().toEqualTypeOf<false>()
expectTypeOf<V2BatchJobWithoutItemIDIsAccepted>().toEqualTypeOf<true>()
