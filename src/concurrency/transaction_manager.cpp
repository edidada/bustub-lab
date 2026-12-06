//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// transaction_manager.cpp
//
// Identification: src/concurrency/transaction_manager.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "concurrency/transaction_manager.h"

#include <memory>
#include <mutex>  // NOLINT
#include <optional>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/column.h"
#include "catalog/schema.h"
#include "common/config.h"
#include "common/exception.h"
#include "common/macros.h"
#include "concurrency/transaction.h"
#include "execution/execution_common.h"
#include "storage/table/table_heap.h"
#include "storage/table/tuple.h"
#include "type/type_id.h"
#include "type/value.h"
#include "type/value_factory.h"

namespace bustub {

/**
 * Begins a new transaction.
 * @param isolation_level an optional isolation level of the transaction.
 * @return an initialized transaction
 */
auto TransactionManager::Begin(IsolationLevel isolation_level) -> Transaction * {
  std::unique_lock<std::shared_mutex> l(txn_map_mutex_);
  auto txn_id = next_txn_id_++;
  auto txn = std::make_unique<Transaction>(txn_id, isolation_level);
  auto *txn_ref = txn.get();
  txn_map_.insert(std::make_pair(txn_id, std::move(txn)));

  txn_ref->read_ts_ = last_commit_ts_.load();

  running_txns_.AddTxn(txn_ref->read_ts_);
  return txn_ref;
}

/** @brief Verify if a txn satisfies serializability. We will not test this function and you can change / remove it as
 * you want. */
auto TransactionManager::VerifyTxn(Transaction *txn) -> bool {
  if (txn->GetWriteSets().empty()) {
    return true;
  }
  std::vector<std::shared_ptr<Transaction>> committed;
  {
    std::shared_lock lock(txn_map_mutex_);
    committed.reserve(txn_map_.size());
    for (const auto &[id, candidate] : txn_map_) {
      if (candidate->GetTransactionState() == TransactionState::COMMITTED &&
          candidate->GetCommitTs() > txn->GetReadTs() && !candidate->GetWriteSets().empty()) {
        committed.push_back(candidate);
      }
    }
  }
  for (const auto &writer : committed) {
    for (const auto &[oid, rids] : writer->GetWriteSets()) {
      auto predicates = txn->GetScanPredicates().find(oid);
      if (predicates == txn->GetScanPredicates().end()) {
        continue;
      }
      auto table = catalog_->GetTable(oid);
      for (auto rid : rids) {
        auto [meta, tuple, link] = GetTupleAndUndoLink(this, table->table_.get(), rid);
        for (auto timestamp : {writer->GetCommitTs() - 1, writer->GetCommitTs()}) {
          Transaction snapshot(0);
          snapshot.read_ts_ = timestamp;
          auto logs = CollectUndoLogs(rid, meta, tuple, link, &snapshot, this);
          auto visible = logs.has_value() ? ReconstructTuple(&table->schema_, tuple, meta, *logs) : std::nullopt;
          if (!visible.has_value()) {
            continue;
          }
          for (const auto &predicate : predicates->second) {
            if (predicate == nullptr) {
              return false;
            }
            auto value = predicate->Evaluate(&*visible, table->schema_);
            if (!value.IsNull() && value.GetAs<bool>()) {
              return false;
            }
          }
        }
      }
    }
  }
  return true;
}

/**
 * Commits a transaction.
 * @param txn the transaction to commit, the txn will be managed by the txn manager so no need to delete it by
 * yourself
 */
auto TransactionManager::Commit(Transaction *txn) -> bool {
  std::unique_lock<std::mutex> commit_lck(commit_mutex_);

  const auto commit_ts = last_commit_ts_.load() + 1;

  if (txn->state_ != TransactionState::RUNNING) {
    throw Exception("txn not in running state");
  }

  if (txn->GetIsolationLevel() == IsolationLevel::SERIALIZABLE) {
    if (!VerifyTxn(txn)) {
      commit_lck.unlock();
      Abort(txn);
      return false;
    }
  }

  for (const auto &[oid, rids] : txn->GetWriteSets()) {
    auto table = catalog_->GetTable(oid);
    for (auto rid : rids) {
      auto guard = table->table_->AcquireTablePageWriteLock(rid);
      auto *page = guard.AsMut<TablePage>();
      auto [meta, tuple] = table->table_->GetTupleWithLockAcquired(rid, page);
      BUSTUB_ENSURE(meta.ts_ == txn->GetTransactionTempTs(), "commit must own its written tuple");
      meta.ts_ = commit_ts;
      table->table_->UpdateTupleInPlaceWithLockAcquired(meta, tuple, rid, page);
    }
  }

  std::unique_lock<std::shared_mutex> lck(txn_map_mutex_);

  txn->commit_ts_ = commit_ts;
  last_commit_ts_.store(commit_ts);

  txn->state_ = TransactionState::COMMITTED;
  running_txns_.UpdateCommitTs(txn->commit_ts_);
  running_txns_.RemoveTxn(txn->read_ts_);

  return true;
}

/**
 * Aborts a transaction
 * @param txn the transaction to abort, the txn will be managed by the txn manager so no need to delete it by yourself
 */
void TransactionManager::Abort(Transaction *txn) {
  if (txn->state_ != TransactionState::RUNNING && txn->state_ != TransactionState::TAINTED) {
    throw Exception("txn not in running / tainted state");
  }

  for (const auto &[oid, rids] : txn->GetWriteSets()) {
    auto table = catalog_->GetTable(oid);
    for (auto rid : rids) {
      auto guard = table->table_->AcquireTablePageWriteLock(rid);
      auto *page = guard.AsMut<TablePage>();
      auto [meta, tuple] = table->table_->GetTupleWithLockAcquired(rid, page);
      BUSTUB_ENSURE(meta.ts_ == txn->GetTransactionTempTs(), "abort must own its written tuple");
      auto link = GetUndoLink(rid);
      if (link.has_value() && link->prev_txn_ == txn->GetTransactionId()) {
        auto log = GetUndoLog(*link);
        auto restored = ReconstructTuple(&table->schema_, tuple, meta, {log});
        table->table_->UpdateTupleInPlaceWithLockAcquired(TupleMeta{log.ts_, log.is_deleted_}, restored.value_or(tuple),
                                                          rid, page);
        UpdateUndoLink(rid, log.prev_version_.IsValid() ? std::make_optional(log.prev_version_) : std::nullopt);
      } else {
        table->table_->UpdateTupleInPlaceWithLockAcquired(TupleMeta{0, true}, tuple, rid, page);
      }
    }
  }

  std::unique_lock<std::shared_mutex> lck(txn_map_mutex_);
  txn->state_ = TransactionState::ABORTED;
  running_txns_.RemoveTxn(txn->read_ts_);
}

/** @brief Stop-the-world garbage collection. Will be called only when all transactions are not accessing the table
 * heap. */
void TransactionManager::GarbageCollection() {
  const auto watermark = GetWatermark();
  std::unordered_set<txn_id_t> needed;
  bool serializable_reader = false;
  {
    std::shared_lock lock(txn_map_mutex_);
    for (const auto &[id, transaction] : txn_map_) {
      auto state = transaction->GetTransactionState();
      if ((state == TransactionState::RUNNING || state == TransactionState::TAINTED) &&
          transaction->GetIsolationLevel() == IsolationLevel::SERIALIZABLE) {
        serializable_reader = true;
      }
    }
  }
  for (const auto &name : catalog_->GetTableNames()) {
    auto table = catalog_->GetTable(name);
    auto iterator = table->table_->MakeEagerIterator();
    while (!iterator.IsEnd()) {
      auto rid = iterator.GetRID();
      ++iterator;
      auto timestamp = table->table_->GetTupleMeta(rid).ts_;
      auto link = GetUndoLink(rid);
      while (timestamp > watermark && link.has_value() && link->IsValid()) {
        auto log = GetUndoLogOptional(*link);
        if (!log.has_value()) {
          break;
        }
        needed.insert(link->prev_txn_);
        timestamp = log->ts_;
        link = log->prev_version_;
      }
    }
  }
  std::unique_lock lock(txn_map_mutex_);
  for (auto entry = txn_map_.begin(); entry != txn_map_.end();) {
    auto state = entry->second->GetTransactionState();
    if (state == TransactionState::RUNNING || state == TransactionState::TAINTED || needed.count(entry->first) != 0 ||
        (serializable_reader && entry->second->GetCommitTs() > watermark && !entry->second->GetWriteSets().empty())) {
      ++entry;
    } else {
      entry = txn_map_.erase(entry);
    }
  }
}

}  // namespace bustub
