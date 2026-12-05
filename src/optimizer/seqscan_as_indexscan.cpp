#include <algorithm>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>
#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/comparison_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "execution/expressions/logic_expression.h"
#include "execution/plans/index_scan_plan.h"
#include "execution/plans/seq_scan_plan.h"
#include "optimizer/optimizer.h"

namespace bustub {
namespace {
using Bindings = std::unordered_map<uint32_t, AbstractExpressionRef>;
/** A residual predicate supplies no key constraint; its full filter remains on the scan. */
auto ConstantAlternatives(const AbstractExpressionRef &expression) -> std::vector<Bindings> {
  if (const auto *logic = dynamic_cast<const LogicExpression *>(expression.get()); logic != nullptr) {
    auto left = ConstantAlternatives(logic->GetChildAt(0));
    auto right = ConstantAlternatives(logic->GetChildAt(1));
    if (logic->logic_type_ == LogicType::Or) {
      left.insert(left.end(), right.begin(), right.end());
      return left.size() <= 128 ? left : std::vector<Bindings>{{}};
    }
    std::vector<Bindings> result;
    if (left.size() * right.size() > 128) {
      return {{}};
    }
    for (const auto &a : left) {
      for (const auto &b : right) {
        auto combined = a;
        combined.insert(b.begin(), b.end());
        result.push_back(std::move(combined));
      }
    }
    return result;
  }
  const auto *comparison = dynamic_cast<const ComparisonExpression *>(expression.get());
  if (comparison != nullptr && comparison->comp_type_ == ComparisonType::Equal) {
    for (uint32_t side = 0; side < 2; side++) {
      const auto *column = dynamic_cast<const ColumnValueExpression *>(comparison->GetChildAt(side).get());
      const auto *constant = dynamic_cast<const ConstantValueExpression *>(comparison->GetChildAt(1 - side).get());
      if (column != nullptr && column->GetTupleIdx() == 0 && constant != nullptr && !constant->val_.IsNull()) {
        return {{{column->GetColIdx(), comparison->GetChildAt(1 - side)}}};
      }
    }
  }
  return {{}};
}
}  // namespace

auto Optimizer::OptimizeSeqScanAsIndexScan(const AbstractPlanNodeRef &plan) -> AbstractPlanNodeRef {
  std::vector<AbstractPlanNodeRef> children;
  for (const auto &child : plan->GetChildren()) {
    children.push_back(OptimizeSeqScanAsIndexScan(child));
  }
  AbstractPlanNodeRef optimized = plan->CloneWithChildren(std::move(children));
  if (optimized->GetType() != PlanType::SeqScan) {
    return optimized;
  }
  const auto &scan = dynamic_cast<const SeqScanPlanNode &>(*optimized);
  if (scan.filter_predicate_ == nullptr) {
    return optimized;
  }
  auto table = catalog_.GetTable(scan.GetTableOid());
  auto alternatives = ConstantAlternatives(scan.filter_predicate_);
  size_t best_length = 0;
  AbstractPlanNodeRef result = optimized;
  for (const auto &index : catalog_.GetTableIndexes(table->name_)) {
    std::vector<std::vector<AbstractExpressionRef>> prefixes;
    size_t minimum_length = index->index_->GetKeyAttrs().size();
    for (const auto &bindings : alternatives) {
      std::vector<AbstractExpressionRef> prefix;
      for (auto attribute : index->index_->GetKeyAttrs()) {
        auto entry = bindings.find(attribute);
        if (entry == bindings.end()) {
          break;
        }
        prefix.push_back(entry->second);
      }
      minimum_length = std::min(minimum_length, prefix.size());
      prefixes.push_back(std::move(prefix));
    }
    if (minimum_length > best_length) {
      auto candidate = std::make_shared<IndexScanPlanNode>(optimized->output_schema_, table->oid_, index->index_oid_,
                                                           scan.filter_predicate_);
      candidate->lookup_prefixes_ = std::move(prefixes);
      result = std::move(candidate);
      best_length = minimum_length;
    }
  }
  return result;
}
}  // namespace bustub
