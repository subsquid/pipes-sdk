export { type BigQueryStateOptions, BigQuerySyncState } from './bigquery-state.js'
export {
  BigQueryWriter,
  type CommitTableStats,
  type ProtoWriterFactory,
  type ProtoWriterLike,
  type RowEncoder,
  type RowEncoderFactory,
  buildProtoDescriptor,
} from './bigquery-store.js'
export { type BigQueryClients, type BigQuerySettings, bigqueryTarget } from './bigquery-target.js'
export { BigQueryTableRegistry } from './bigquery-tracker.js'
export { BIGQUERY_ERROR_CODES, BigQueryTargetError } from './errors.js'
export {
  type PartitioningOptions,
  type PartitioningSetting,
  type SyncTableLocation,
  type TrackedTable,
  ensureTrackedTable,
  partitioningWithDefaults,
  syncTableDdl,
  trackedTableDdl,
} from './tables.js'
