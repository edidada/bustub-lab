#include "execution/executors/insert_executor.h"

#include <utility>
#include <vector>
#include "catalog/catalog.h"
#include "common/exception.h"
#include "concurrency/transaction_manager.h"
#include "type/value_factory.h"

namespace bustub {
InsertExecutor::InsertExecutor(ExecutorContext *exec_ctx, const InsertPlanNode *plan,
                               std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)) {}
void InsertExecutor::Init() {
  child_executor_->Init();
  has_emitted_ = false;
}
auto InsertExecutor::Next(std::vector<Tuple> *tuple_batch, std::vector<RID> *rid_batch, size_t batch_size) -> bool {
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
  while (child_executor_->Next(&tuples, &rids, BUSTUB_BATCH_SIZE)) {
    for (const auto &tuple : tuples) {
      auto rid = heap->InsertTuple(TupleMeta{txn->GetTransactionTempTs(), false}, tuple);
      if (!rid.has_value()) {
        throw ExecutionException("insert tuple does not fit table page");
      }
      txn->AppendWriteSet(table->oid_, *rid);
      for (const auto &index : indexes) {
        auto key = tuple.KeyFromTuple(table->schema_, index->key_schema_, index->index_->GetKeyAttrs());
        if (!index->index_->InsertEntry(key, *rid, txn)) {
          txn->SetTainted();
          throw ExecutionException("duplicate index key");
        }
      }
      count++;
    }
  }
  has_emitted_ = true;
  tuple_batch->emplace_back(std::vector<Value>{ValueFactory::GetIntegerValue(count)}, &GetOutputSchema());
  rid_batch->emplace_back(RID{});
  return true;
}
}  // namespace bustub
