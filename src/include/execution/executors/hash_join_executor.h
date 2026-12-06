//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// hash_join_executor.h
//
// Identification: src/include/execution/executors/hash_join_executor.h
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once

#include <array>
#include <memory>
#include <optional>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/util/hash_util.h"
#include "execution/executor_context.h"
#include "execution/executors/abstract_executor.h"
#include "execution/plans/hash_join_plan.h"
#include "storage/table/tuple.h"

namespace bustub {

/** A join key, i.e. a list of values from the join key expressions. */
struct HashJoinKey {
  std::vector<Value> values_;

  auto operator==(const HashJoinKey &other) const -> bool {
    if (values_.size() != other.values_.size()) {
      return false;
    }
    for (size_t i = 0; i < values_.size(); i++) {
      if (values_[i].IsNull() || other.values_[i].IsNull()) {
        return false;
      }
      if (values_[i].CompareEquals(other.values_[i]) != CmpBool::CmpTrue) {
        return false;
      }
    }
    return true;
  }
};

/** Hasher for HashJoinKey. */
struct HashJoinKeyHasher {
  auto operator()(const HashJoinKey &key) const -> size_t {
    size_t hash = 0;
    for (const auto &value : key.values_) {
      if (!value.IsNull()) {
        hash = HashUtil::CombineHashes(hash, HashUtil::HashValue(&value));
      }
    }
    return hash;
  }
};

/**
 * HashJoinExecutor executes a nested-loop JOIN on two tables.
 */
class HashJoinExecutor : public AbstractExecutor {
 public:
  HashJoinExecutor(ExecutorContext *exec_ctx, const HashJoinPlanNode *plan,
                   std::unique_ptr<AbstractExecutor> &&left_child, std::unique_ptr<AbstractExecutor> &&right_child);

  ~HashJoinExecutor() override;
  void Init() override;

  auto Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
            size_t batch_size) -> bool override;

  /** @return The output schema for the join */
  auto GetOutputSchema() const -> const Schema & override { return plan_->OutputSchema(); };

 private:
  /** The HashJoin plan node to be executed. */
  const HashJoinPlanNode *plan_;

  /** The left child executor */
  std::unique_ptr<AbstractExecutor> left_executor_;

  /** The right child executor */
  std::unique_ptr<AbstractExecutor> right_executor_;

  static constexpr size_t PARTITIONS = 16;
  std::array<std::vector<page_id_t>, PARTITIONS> left_pages_;
  std::array<std::vector<page_id_t>, PARTITIONS> right_pages_;
  std::unordered_map<HashJoinKey, std::vector<Tuple>, HashJoinKeyHasher> hash_table_;
  size_t partition_{0};
  size_t build_page_{0};
  size_t probe_page_{0};
  uint32_t probe_slot_{0};
  size_t probe_index_{0};
  bool loaded_{false};
  bool unmatched_phase_{false};
  std::vector<bool> matched_;
  std::optional<Tuple> left_tuple_;
  const std::vector<Tuple> *matches_{nullptr};
  size_t match_pos_{0};
  void Cleanup();
  void Partition(AbstractExecutor *child, const std::vector<AbstractExpressionRef> &expressions,
                 std::array<std::vector<page_id_t>, PARTITIONS> *partitions);
  auto MakeKey(const Tuple &tuple, const Schema &schema,
               const std::vector<AbstractExpressionRef> &expressions) -> HashJoinKey;
  void LoadBuildPage();
  auto NextProbe() -> std::optional<Tuple>;
};

}  // namespace bustub
