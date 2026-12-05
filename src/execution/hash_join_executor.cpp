//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// hash_join_executor.cpp
//
// Identification: src/execution/hash_join_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/hash_join_executor.h"

#include <memory>
#include <utility>
#include <vector>

#include "binder/table_ref/bound_join_ref.h"
#include "common/exception.h"
#include "common/macros.h"
#include "storage/page/intermediate_result_page.h"
#include "type/value_factory.h"

namespace bustub {

/**
 * Construct a new HashJoinExecutor instance.
 * @param exec_ctx The executor context
 * @param plan The HashJoin join plan to be executed
 * @param left_child The child executor that produces tuples for the left side of join
 * @param right_child The child executor that produces tuples for the right side of join
 */
HashJoinExecutor::HashJoinExecutor(ExecutorContext *exec_ctx, const HashJoinPlanNode *plan,
                                   std::unique_ptr<AbstractExecutor> &&left_child,
                                   std::unique_ptr<AbstractExecutor> &&right_child)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      left_executor_(std::move(left_child)),
      right_executor_(std::move(right_child)) {
  if (plan->GetJoinType() != JoinType::LEFT && plan->GetJoinType() != JoinType::INNER) {
    // Note for Spring 2025: You ONLY need to implement left join and inner join.
    throw bustub::NotImplementedException(fmt::format("join type {} not supported", plan->GetJoinType()));
  }
}

HashJoinExecutor::~HashJoinExecutor() { Cleanup(); }

void HashJoinExecutor::Cleanup() {
  auto *bpm = exec_ctx_->GetBufferPoolManager();
  for (auto *side : {&left_pages_, &right_pages_}) {
    for (auto &partition : *side) {
      for (auto id : partition) {
        bpm->DeletePage(id);
      }
      partition.clear();
    }
  }
}

auto HashJoinExecutor::MakeKey(const Tuple &tuple, const Schema &schema,
                               const std::vector<AbstractExpressionRef> &expressions) -> HashJoinKey {
  HashJoinKey key;
  for (const auto &expression : expressions) {
    key.values_.push_back(expression->Evaluate(&tuple, schema));
  }
  return key;
}

void HashJoinExecutor::Partition(AbstractExecutor *child, const std::vector<AbstractExpressionRef> &expressions,
                                 std::array<std::vector<page_id_t>, PARTITIONS> *partitions) {
  auto *bpm = exec_ctx_->GetBufferPoolManager();
  std::vector<Tuple> tuples;
  std::vector<RID> rids;
  HashJoinKeyHasher hasher;
  while (child->Next(&tuples, &rids, BUSTUB_BATCH_SIZE)) {
    for (const auto &tuple : tuples) {
      auto key = MakeKey(tuple, child->GetOutputSchema(), expressions);
      auto &pages = (*partitions)[hasher(key) % PARTITIONS];
      if (!pages.empty()) {
        auto guard = bpm->WritePage(pages.back());
        if (guard.AsMut<IntermediateResultPage>()->InsertTuple(tuple)) {
          continue;
        }
      }
      auto id = bpm->NewPage();
      pages.push_back(id);
      auto guard = bpm->WritePage(id);
      auto *page = guard.AsMut<IntermediateResultPage>();
      page->Init();
      if (!page->InsertTuple(tuple)) {
        throw ExecutionException("hash join tuple exceeds page capacity");
      }
    }
  }
}

void HashJoinExecutor::Init() {
  Cleanup();
  hash_table_.clear();
  matches_ = nullptr;
  left_tuple_.reset();
  matched_.clear();
  partition_ = 0;
  build_page_ = 0;
  loaded_ = false;
  left_executor_->Init();
  right_executor_->Init();
  Partition(left_executor_.get(), plan_->LeftJoinKeyExpressions(), &left_pages_);
  Partition(right_executor_.get(), plan_->RightJoinKeyExpressions(), &right_pages_);
}

void HashJoinExecutor::LoadBuildPage() {
  hash_table_.clear();
  matches_ = nullptr;
  match_pos_ = 0;
  probe_page_ = 0;
  probe_slot_ = 0;
  probe_index_ = 0;
  auto *bpm = exec_ctx_->GetBufferPoolManager();
  if (build_page_ == 0) {
    size_t count = 0;
    for (auto id : left_pages_[partition_]) {
      auto guard = bpm->ReadPage(id);
      count += guard.As<IntermediateResultPage>()->GetTupleCount();
    }
    matched_.assign(count, false);
  }
  unmatched_phase_ = build_page_ >= right_pages_[partition_].size();
  if (!unmatched_phase_) {
    // One page of build tuples at a time bounds payload memory even for skewed partitions.
    auto guard = bpm->ReadPage(right_pages_[partition_][build_page_]);
    auto *page = guard.As<IntermediateResultPage>();
    for (uint32_t i = 0; i < page->GetTupleCount(); i++) {
      auto tuple = page->GetTuple(i);
      auto key = MakeKey(tuple, right_executor_->GetOutputSchema(), plan_->RightJoinKeyExpressions());
      bool has_null = false;
      for (const auto &value : key.values_) {
        has_null = has_null || value.IsNull();
      }
      if (!has_null) {
        hash_table_[std::move(key)].push_back(std::move(tuple));
      }
    }
  }
  loaded_ = true;
}

auto HashJoinExecutor::NextProbe() -> std::optional<Tuple> {
  auto *bpm = exec_ctx_->GetBufferPoolManager();
  while (probe_page_ < left_pages_[partition_].size()) {
    auto guard = bpm->ReadPage(left_pages_[partition_][probe_page_]);
    auto *page = guard.As<IntermediateResultPage>();
    if (probe_slot_ < page->GetTupleCount()) {
      return page->GetTuple(probe_slot_++);
    }
    probe_page_++;
    probe_slot_ = 0;
  }
  return std::nullopt;
}

auto HashJoinExecutor::Next(std::vector<Tuple> *tuple_batch, std::vector<RID> *rid_batch, size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();
  const auto &left_schema = left_executor_->GetOutputSchema();
  const auto &right_schema = right_executor_->GetOutputSchema();
  auto emit = [&](const Tuple &left, const Tuple *right) {
    std::vector<Value> values;
    for (uint32_t i = 0; i < left_schema.GetColumnCount(); i++) {
      values.push_back(left.GetValue(&left_schema, i));
    }
    for (uint32_t i = 0; i < right_schema.GetColumnCount(); i++) {
      values.push_back(right == nullptr ? ValueFactory::GetNullValueByType(right_schema.GetColumn(i).GetType())
                                        : right->GetValue(&right_schema, i));
    }
    tuple_batch->emplace_back(std::move(values), &GetOutputSchema());
    rid_batch->emplace_back(RID{});
  };
  while (tuple_batch->size() < batch_size && partition_ < PARTITIONS) {
    if (matches_ != nullptr && match_pos_ < matches_->size()) {
      emit(*left_tuple_, &(*matches_)[match_pos_++]);
      continue;
    }
    if (!loaded_) {
      LoadBuildPage();
    }
    if (!unmatched_phase_ || plan_->GetJoinType() == JoinType::LEFT) {
      auto tuple = NextProbe();
      if (tuple.has_value()) {
        size_t index = probe_index_++;
        if (unmatched_phase_) {
          if (!matched_[index]) {
            emit(*tuple, nullptr);
          }
        } else {
          auto key = MakeKey(*tuple, left_schema, plan_->LeftJoinKeyExpressions());
          auto found = hash_table_.find(key);
          matches_ = found == hash_table_.end() ? nullptr : &found->second;
          match_pos_ = 0;
          if (matches_ != nullptr) {
            matched_[index] = true;
            left_tuple_ = std::move(tuple);
          }
        }
        continue;
      }
    }
    loaded_ = false;
    if (unmatched_phase_) {
      auto *bpm = exec_ctx_->GetBufferPoolManager();
      for (auto *side : {&left_pages_, &right_pages_}) {
        for (auto id : (*side)[partition_]) {
          bpm->DeletePage(id);
        }
        (*side)[partition_].clear();
      }
      partition_++;
      build_page_ = 0;
    } else {
      build_page_++;
    }
  }
  return !tuple_batch->empty();
}

}  // namespace bustub
