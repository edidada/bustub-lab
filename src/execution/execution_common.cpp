//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// execution_common.cpp
//
// Identification: src/execution/execution_common.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/execution_common.h"

#include "catalog/catalog.h"
#include "common/macros.h"
#include "concurrency/transaction_manager.h"
#include "fmt/core.h"
#include "storage/table/table_heap.h"
#include "type/value_factory.h"

namespace bustub {

TupleComparator::TupleComparator(std::vector<OrderBy> order_bys) : order_bys_(std::move(order_bys)) {}

/** TODO(P3): Implement the comparison method */
auto TupleComparator::operator()(const SortEntry &entry_a, const SortEntry &entry_b) const -> bool {
  const auto &key_a = entry_a.first;
  const auto &key_b = entry_b.first;
  BUSTUB_ASSERT(key_a.size() == order_bys_.size(), "sort key size mismatch");
  BUSTUB_ASSERT(key_b.size() == order_bys_.size(), "sort key size mismatch");

  for (size_t i = 0; i < order_bys_.size(); i++) {
    const auto &value_a = key_a[i];
    const auto &value_b = key_b[i];
    const auto order_type = std::get<0>(order_bys_[i]);
    const auto null_type = std::get<1>(order_bys_[i]);
    if (value_a.CompareExactlyEquals(value_b)) {
      continue;
    }
    if (value_a.IsNull() || value_b.IsNull()) {
      bool null_first = false;
      switch (null_type) {
        case OrderByNullType::NULLS_FIRST:
          null_first = true;
          break;
        case OrderByNullType::NULLS_LAST:
          null_first = false;
          break;
        default:
          null_first = order_type != OrderByType::DESC;
          break;
      }
      return value_a.IsNull() ? null_first : !null_first;
    }
    bool less = value_a.CompareLessThan(value_b) == CmpBool::CmpTrue;
    if (order_type == OrderByType::DESC) {
      return !less;
    }
    return less;
  }
  return false;
}

/**
 * Generate sort key for a tuple based on the order by expressions.
 *
 * TODO(P3): Implement this method.
 */
auto GenerateSortKey(const Tuple &tuple, const std::vector<OrderBy> &order_bys, const Schema &schema) -> SortKey {
  SortKey key;
  key.reserve(order_bys.size());
  for (const auto &order_by : order_bys) {
    key.emplace_back(std::get<2>(order_by)->Evaluate(&tuple, schema));
  }
  return key;
}

/**
 * Above are all you need for P3.
 * You can ignore the remaining part of this file until P4.
 */

namespace {
auto UndoSchema(const Schema *schema, const std::vector<bool> &fields) -> Schema {
  std::vector<uint32_t> attributes;
  attributes.reserve(fields.size());
  for (uint32_t column = 0; column < fields.size(); column++) {
    if (fields[column]) {
      attributes.push_back(column);
    }
  }
  return Schema::CopySchema(schema, attributes);
}
}  // namespace

/**
 * @brief Reconstruct a tuple by applying the provided undo logs from the base tuple. All logs in the undo_logs are
 * applied regardless of the timestamp
 *
 * @param schema The schema of the base tuple and the returned tuple.
 * @param base_tuple The base tuple to start the reconstruction from.
 * @param base_meta The metadata of the base tuple.
 * @param undo_logs The list of undo logs to apply during the reconstruction, the front is applied first.
 * @return An optional tuple that represents the reconstructed tuple. If the tuple is deleted as the result, returns
 * std::nullopt.
 */
auto ReconstructTuple(const Schema *schema, const Tuple &base_tuple, const TupleMeta &base_meta,
                      const std::vector<UndoLog> &undo_logs) -> std::optional<Tuple> {
  std::vector<Value> values;
  values.reserve(schema->GetColumnCount());
  for (uint32_t column = 0; column < schema->GetColumnCount(); column++) {
    values.push_back(base_meta.is_deleted_ ? ValueFactory::GetNullValueByType(schema->GetColumn(column).GetType())
                                           : base_tuple.GetValue(schema, column));
  }
  bool deleted = base_meta.is_deleted_;
  for (const auto &log : undo_logs) {
    deleted = log.is_deleted_;
    if (deleted) {
      continue;
    }
    auto partial_schema = UndoSchema(schema, log.modified_fields_);
    uint32_t source = 0;
    for (uint32_t column = 0; column < log.modified_fields_.size(); column++) {
      if (log.modified_fields_[column]) {
        values[column] = log.tuple_.GetValue(&partial_schema, source++);
      }
    }
  }
  return deleted ? std::nullopt : std::make_optional<Tuple>(values, schema);
}

/**
 * @brief Collects the undo logs sufficient to reconstruct the tuple w.r.t. the txn.
 *
 * @param rid The RID of the tuple.
 * @param base_meta The metadata of the base tuple.
 * @param base_tuple The base tuple.
 * @param undo_link The undo link to the latest undo log.
 * @param txn The transaction.
 * @param txn_mgr The transaction manager.
 * @return An optional vector of undo logs to pass to ReconstructTuple(). std::nullopt if the tuple did not exist at the
 * time.
 */
auto CollectUndoLogs(RID rid, const TupleMeta &base_meta, const Tuple &base_tuple, std::optional<UndoLink> undo_link,
                     Transaction *txn, TransactionManager *txn_mgr) -> std::optional<std::vector<UndoLog>> {
  std::vector<UndoLog> logs;
  auto timestamp = base_meta.ts_;
  if (timestamp == txn->GetTransactionTempTs() || timestamp <= txn->GetReadTs()) {
    return logs;
  }
  while (timestamp > txn->GetReadTs()) {
    if (!undo_link.has_value() || !undo_link->IsValid()) {
      return std::nullopt;
    }
    auto log = txn_mgr->GetUndoLogOptional(*undo_link);
    if (!log.has_value()) {
      return std::nullopt;
    }
    logs.push_back(*log);
    timestamp = log->ts_;
    undo_link = log->prev_version_;
  }
  return logs;
}

/**
 * @brief Generates a new undo log as the transaction tries to modify this tuple at the first time.
 *
 * @param schema The schema of the table.
 * @param base_tuple The base tuple before the update, the one retrieved from the table heap. nullptr if the tuple is
 * deleted.
 * @param target_tuple The target tuple after the update. nullptr if this is a deletion.
 * @param ts The timestamp of the base tuple.
 * @param prev_version The undo link to the latest undo log of this tuple.
 * @return The generated undo log.
 */
auto GenerateNewUndoLog(const Schema *schema, const Tuple *base_tuple, const Tuple *target_tuple, timestamp_t ts,
                        UndoLink prev_version) -> UndoLog {
  std::vector<bool> fields(schema->GetColumnCount(), false);
  if (base_tuple == nullptr) {
    return {true, fields, Tuple{}, ts, prev_version};
  }
  std::vector<Value> values;
  values.reserve(schema->GetColumnCount());
  for (uint32_t column = 0; column < schema->GetColumnCount(); column++) {
    auto before = base_tuple->GetValue(schema, column);
    if (target_tuple == nullptr || !before.CompareExactlyEquals(target_tuple->GetValue(schema, column))) {
      fields[column] = true;
      values.push_back(before);
    }
  }
  auto partial_schema = UndoSchema(schema, fields);
  return {false, fields, Tuple(values, &partial_schema), ts, prev_version};
}

/**
 * @brief Generate the updated undo log to replace the old one, whereas the tuple is already modified by this txn once.
 *
 * @param schema The schema of the table.
 * @param base_tuple The base tuple before the update, the one retrieved from the table heap. nullptr if the tuple is
 * deleted.
 * @param target_tuple The target tuple after the update. nullptr if this is a deletion.
 * @param log The original undo log.
 * @return The updated undo log.
 */
auto GenerateUpdatedUndoLog(const Schema *schema, const Tuple *base_tuple, const Tuple *target_tuple,
                            const UndoLog &log) -> UndoLog {
  if (log.is_deleted_) {
    return log;
  }
  auto fields = log.modified_fields_;
  auto previous_schema = UndoSchema(schema, fields);
  std::vector<Value> values;
  values.reserve(schema->GetColumnCount());
  uint32_t source = 0;
  for (uint32_t column = 0; column < schema->GetColumnCount(); column++) {
    if (fields[column]) {
      values.push_back(log.tuple_.GetValue(&previous_schema, source++));
    } else {
      BUSTUB_ENSURE(base_tuple != nullptr, "deleted tuple undo must contain its complete before image");
      auto before = base_tuple->GetValue(schema, column);
      if (target_tuple == nullptr || !before.CompareExactlyEquals(target_tuple->GetValue(schema, column))) {
        fields[column] = true;
        values.push_back(before);
      }
    }
  }
  auto partial_schema = UndoSchema(schema, fields);
  return {false, fields, Tuple(values, &partial_schema), log.ts_, log.prev_version_};
}

void WriteTupleVersion(TransactionManager *txn_mgr, Transaction *txn, TableHeap *heap, table_oid_t table_oid, RID rid,
                       const Schema *schema, const Tuple *target, bool require_deleted) {
  auto [meta, before, link] = GetTupleAndUndoLink(txn_mgr, heap, rid);
  const auto temporary_ts = txn->GetTransactionTempTs();
  if (meta.ts_ != temporary_ts && meta.ts_ > txn->GetReadTs()) {
    txn->SetTainted();
    throw ExecutionException("MVCC write-write conflict");
  }
  if (require_deleted && !meta.is_deleted_) {
    txn->SetTainted();
    throw ExecutionException("duplicate live primary key");
  }
  if (meta.ts_ == temporary_ts) {
    if (link.has_value() && link->prev_txn_ == txn->GetTransactionId()) {
      auto log = txn_mgr->GetUndoLog(*link);
      txn->ModifyUndoLog(link->prev_log_idx_,
                         GenerateUpdatedUndoLog(schema, meta.is_deleted_ ? nullptr : &before, target, log));
    }
  } else {
    auto log =
        GenerateNewUndoLog(schema, meta.is_deleted_ ? nullptr : &before, target, meta.ts_, link.value_or(UndoLink{}));
    link = txn->AppendUndoLog(log);
  }
  auto unchanged = [expected_meta = meta, expected_tuple = before](const TupleMeta &current, const Tuple &tuple, RID,
                                                                   std::optional<UndoLink>) {
    return current == expected_meta && IsTupleContentEqual(tuple, expected_tuple);
  };
  if (!UpdateTupleAndUndoLink(txn_mgr, rid, link, heap, txn, TupleMeta{temporary_ts, target == nullptr},
                              target == nullptr ? before : *target, std::move(unchanged))) {
    txn->SetTainted();
    throw ExecutionException("MVCC concurrent row modification");
  }
  txn->AppendWriteSet(table_oid, rid);
}

auto InsertTupleVersion(TransactionManager *txn_mgr, Transaction *txn, Catalog *catalog, table_oid_t table_oid,
                        const Tuple &tuple) -> RID {
  auto table = catalog->GetTable(table_oid);
  auto indexes = catalog->GetTableIndexes(table->name_);
  for (const auto &index : indexes) {
    auto key = tuple.KeyFromTuple(table->schema_, index->key_schema_, index->index_->GetKeyAttrs());
    std::vector<RID> existing;
    index->index_->ScanKey(key, &existing, txn);
    if (!existing.empty()) {
      WriteTupleVersion(txn_mgr, txn, table->table_.get(), table_oid, existing.front(), &table->schema_, &tuple, true);
      return existing.front();
    }
  }
  auto rid = table->table_->InsertTuple(TupleMeta{txn->GetTransactionTempTs(), false}, tuple);
  if (!rid.has_value()) {
    txn->SetTainted();
    throw ExecutionException("insert tuple exceeds table page capacity");
  }
  txn->AppendWriteSet(table_oid, *rid);
  for (const auto &index : indexes) {
    auto key = tuple.KeyFromTuple(table->schema_, index->key_schema_, index->index_->GetKeyAttrs());
    if (!index->index_->InsertEntry(key, *rid, txn)) {
      txn->SetTainted();
      throw ExecutionException("concurrent primary key insertion conflict");
    }
  }
  return *rid;
}

void TxnMgrDbg(const std::string &info, TransactionManager *txn_mgr, const TableInfo *table_info,
               TableHeap *table_heap) {
  fmt::println(stderr, "debug_hook: {}", info);
  auto iterator = table_heap->MakeEagerIterator();
  while (!iterator.IsEnd()) {
    auto rid = iterator.GetRID();
    ++iterator;
    auto [meta, tuple, link] = GetTupleAndUndoLink(txn_mgr, table_heap, rid);
    fmt::println(stderr, "RID={}/{} ts={} deleted={} tuple={}", rid.GetPageId(), rid.GetSlotNum(), meta.ts_,
                 meta.is_deleted_, tuple.ToString(&table_info->schema_));
    while (link.has_value() && link->IsValid()) {
      auto log = txn_mgr->GetUndoLogOptional(*link);
      if (!log.has_value()) {
        fmt::println(stderr, "  missing undo owner={}", link->prev_txn_);
        break;
      }
      auto partial_schema = UndoSchema(&table_info->schema_, log->modified_fields_);
      fmt::println(stderr, "  txn={}@{} ts={} deleted={} tuple={}", link->prev_txn_, link->prev_log_idx_, log->ts_,
                   log->is_deleted_, log->tuple_.ToString(&partial_schema));
      link = log->prev_version_;
    }
  }
}

}  // namespace bustub
