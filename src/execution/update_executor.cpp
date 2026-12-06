#include "execution/executors/update_executor.h"

#include <utility>
#include <vector>
#include "catalog/catalog.h"
#include "common/exception.h"
#include "execution/execution_common.h"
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
  std::vector<Tuple> pending_inserts;
  pending_inserts.reserve(targets.size());
  auto indexes = exec_ctx_->GetCatalog()->GetTableIndexes(table->name_);
  for (const auto &[rid, tuple] : targets) {
    std::vector<Value> values;
    values.reserve(plan_->target_expressions_.size());
    for (const auto &expression : plan_->target_expressions_) {
      values.emplace_back(expression->Evaluate(&tuple, table->schema_));
    }
    Tuple replacement(std::move(values), &table->schema_);
    bool changed_key = false;
    for (const auto &index : indexes) {
      auto before = tuple.KeyFromTuple(table->schema_, index->key_schema_, index->index_->GetKeyAttrs());
      auto after = replacement.KeyFromTuple(table->schema_, index->key_schema_, index->index_->GetKeyAttrs());
      changed_key = changed_key || !IsTupleContentEqual(before, after);
    }
    WriteTupleVersion(exec_ctx_->GetTransactionManager(), txn, heap, table->oid_, rid, &table->schema_,
                      changed_key ? nullptr : &replacement);
    if (changed_key) {
      pending_inserts.push_back(std::move(replacement));
    }
    count++;
  }
  for (const auto &tuple : pending_inserts) {
    InsertTupleVersion(exec_ctx_->GetTransactionManager(), txn, exec_ctx_->GetCatalog(), table->oid_, tuple);
  }
  has_emitted_ = true;
  tuple_batch->emplace_back(std::vector<Value>{ValueFactory::GetIntegerValue(count)}, &GetOutputSchema());
  rid_batch->emplace_back(RID{});
  return true;
}
}  // namespace bustub
