//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// index_scan_executor.cpp
//
// Identification: src/execution/index_scan_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/index_scan_executor.h"

#include <memory>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/macros.h"
#include "concurrency/transaction_manager.h"
#include "execution/execution_common.h"

namespace bustub {

namespace {

/** Dispatch ordered and prefix scans to the physical key width selected by the catalog. */
template <size_t Size>
void CollectRange(Index *index, const std::vector<Value> &prefix, std::vector<RID> *rids) {
  using TreeIndex = BPlusTreeIndex<GenericKey<Size>, RID, GenericComparator<Size>>;
  auto *tree = dynamic_cast<TreeIndex *>(index);
  if (tree == nullptr) {
    throw ExecutionException("index key width does not match catalog");
  }
  Schema schema = *index->GetKeySchema();
  auto values = prefix;
  for (size_t i = prefix.size(); i < schema.GetColumnCount(); i++) {
    values.push_back(Type::GetMinValue(schema.GetColumn(i).GetType()));
  }
  GenericKey<Size> lower;
  lower.SetFromKey(Tuple(values, &schema));
  auto iter = prefix.empty() ? tree->GetBeginIterator() : tree->GetBeginIterator(lower);
  for (; !iter.IsEnd(); ++iter) {
    for (uint32_t i = 0; i < prefix.size(); i++) {
      if ((*iter).first.ToValue(&schema, i).CompareEquals(prefix[i]) != CmpBool::CmpTrue) {
        return;
      }
    }
    rids->push_back((*iter).second);
  }
}

void DispatchRange(Index *index, const std::vector<Value> &prefix, std::vector<RID> *rids) {
  uint32_t width = 0;
  for (const auto &column : index->GetKeySchema()->GetColumns()) {
    width += column.GetStorageSize();
  }
  if (width <= 4) {
    CollectRange<4>(index, prefix, rids);
  } else if (width <= 8) {
    CollectRange<8>(index, prefix, rids);
  } else if (width <= 16) {
    CollectRange<16>(index, prefix, rids);
  } else if (width <= 32) {
    CollectRange<32>(index, prefix, rids);
  } else if (width <= 64) {
    CollectRange<64>(index, prefix, rids);
  } else {
    throw ExecutionException("unsupported index key width");
  }
}

}  // namespace

/**
 * Creates a new index scan executor.
 * @param exec_ctx the executor context
 * @param plan the index scan plan to be executed
 */
IndexScanExecutor::IndexScanExecutor(ExecutorContext *exec_ctx, const IndexScanPlanNode *plan)
    : AbstractExecutor(exec_ctx), plan_(plan) {}

void IndexScanExecutor::Init() {
  exec_ctx_->GetTransaction()->AppendScanPredicate(plan_->GetTableOid(), plan_->filter_predicate_);
  rids_.clear();
  rid_pos_ = 0;

  auto catalog = exec_ctx_->GetCatalog();
  table_info_ = catalog->GetTable(plan_->table_oid_);
  BUSTUB_ASSERT(table_info_ != nullptr, "table not found");
  auto index_info = catalog->GetIndex(plan_->index_oid_);
  BUSTUB_ASSERT(index_info != nullptr, "index not found");
  auto *index = index_info->index_.get();
  auto *txn = exec_ctx_->GetTransaction();

  if (!plan_->lookup_prefixes_.empty()) {
    std::unordered_set<RID> seen;
    Tuple dummy;
    for (const auto &expressions : plan_->lookup_prefixes_) {
      std::vector<Value> values;
      values.reserve(expressions.size());
      for (const auto &expression : expressions) {
        values.push_back(expression->Evaluate(&dummy, *index->GetKeySchema()));
      }
      std::vector<RID> found;
      if (values.size() == index->GetKeySchema()->GetColumnCount()) {
        index->ScanKey(Tuple(values, index->GetKeySchema()), &found, txn);
      } else {
        DispatchRange(index, values, &found);
      }
      for (auto rid : found) {
        if (seen.insert(rid).second) {
          rids_.push_back(rid);
        }
      }
    }
    return;
  }
  if (!plan_->pred_keys_.empty()) {
    Tuple dummy;
    std::vector<Value> values;
    values.reserve(plan_->pred_keys_.size());
    for (const auto &expression : plan_->pred_keys_) {
      values.push_back(expression->Evaluate(&dummy, *index->GetKeySchema()));
    }
    index->ScanKey(Tuple(values, index->GetKeySchema()), &rids_, txn);
    return;
  }
  DispatchRange(index, {}, &rids_);
}

auto IndexScanExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                             size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();

  auto *table_heap = table_info_->table_.get();
  while (rid_pos_ < rids_.size() && tuple_batch->size() < batch_size) {
    auto rid = rids_[rid_pos_++];
    auto [meta, tuple, link] = GetTupleAndUndoLink(exec_ctx_->GetTransactionManager(), table_heap, rid);
    auto logs =
        CollectUndoLogs(rid, meta, tuple, link, exec_ctx_->GetTransaction(), exec_ctx_->GetTransactionManager());
    auto visible = logs.has_value() ? ReconstructTuple(&table_info_->schema_, tuple, meta, *logs) : std::nullopt;
    if (!visible.has_value()) {
      continue;
    }
    if (plan_->filter_predicate_ != nullptr) {
      auto pred = plan_->filter_predicate_->Evaluate(&(*visible), plan_->OutputSchema());
      if (pred.IsNull() || pred.GetAs<int8_t>() != 1) {
        continue;
      }
    }
    tuple_batch->emplace_back(*visible);
    rid_batch->emplace_back(rid);
  }

  return !tuple_batch->empty();
}

}  // namespace bustub
