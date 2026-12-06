#include "execution/executors/update_executor.h"

#include <utility>
#include <vector>
#include "catalog/catalog.h"
#include "common/exception.h"
#include "type/value_factory.h"

namespace bustub {
UpdateExecutor::UpdateExecutor(ExecutorContext *exec_ctx, const UpdatePlanNode *plan,
                               std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)) {}
void UpdateExecutor::Init() {
  child_executor_->Init();
  has_emitted_ = false;
  table_info_ = exec_ctx_->GetCatalog()->GetTable(plan_->GetTableOid()).get();
}
auto UpdateExecutor::Next(std::vector<Tuple> *tuple_batch, std::vector<RID> *rid_batch, size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();
  if (has_emitted_ || batch_size == 0) {
    return false;
  }
  auto table = exec_ctx_->GetCatalog()->GetTable(plan_->GetTableOid());
  auto indexes = exec_ctx_->GetCatalog()->GetTableIndexes(table->name_);
  auto *heap = table->table_.get();
  auto *txn = exec_ctx_->GetTransaction();
  int32_t count = 0;
  std::vector<Tuple> tuples;
  std::vector<RID> rids;
  // Consume the child before modifying its access path (Halloween protection).
  std::vector<std::pair<RID, Tuple>> targets;
  while (child_executor_->Next(&tuples, &rids, BUSTUB_BATCH_SIZE)) {
    for (size_t i = 0; i < tuples.size(); i++) {
      targets.emplace_back(rids[i], tuples[i]);
    }
  }
  for (const auto &[rid, tuple] : targets) {
    if (heap->GetTupleMeta(rid).is_deleted_) {
      continue;
    }
    heap->UpdateTupleMeta(TupleMeta{0, true}, rid);
    for (const auto &index : indexes) {
      auto key = tuple.KeyFromTuple(table->schema_, index->key_schema_, index->index_->GetKeyAttrs());
      index->index_->DeleteEntry(key, rid, txn);
    }
    std::vector<Value> values;
    values.reserve(plan_->target_expressions_.size());
    for (const auto &expression : plan_->target_expressions_) {
      values.emplace_back(expression->Evaluate(&tuple, table->schema_));
    }
    Tuple replacement(std::move(values), &table->schema_);
    auto new_rid = heap->InsertTuple(TupleMeta{0, false}, replacement);
    if (!new_rid.has_value()) {
      throw ExecutionException("updated tuple does not fit table page");
    }
    for (const auto &index : indexes) {
      auto key = replacement.KeyFromTuple(table->schema_, index->key_schema_, index->index_->GetKeyAttrs());
      if (!index->index_->InsertEntry(key, *new_rid, txn)) {
        throw ExecutionException("duplicate updated index key");
      }
    }
    count++;
  }
  has_emitted_ = true;
  tuple_batch->emplace_back(std::vector<Value>{ValueFactory::GetIntegerValue(count)}, &GetOutputSchema());
  rid_batch->emplace_back(RID{});
  return true;
}
}  // namespace bustub
