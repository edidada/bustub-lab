#include <algorithm>
#include <map>
#include <mutex>  // NOLINT
#include <random>
#include <set>
#include <string>
#include <thread>  // NOLINT
#include <utility>
#include <vector>
#include "catalog/column.h"
#include "common/bustub_instance.h"
#include "concurrency/transaction_manager.h"
#include "concurrency/watermark.h"
#include "execution/execution_common.h"
#include "gtest/gtest.h"
#include "type/value_factory.h"

namespace bustub {
TEST(TxnIndependentTest, RandomWatermarkMultisetOracle) {
  Watermark watermark(0);
  std::multiset<timestamp_t> active;
  std::vector<timestamp_t> entries;
  std::mt19937 random(15445);
  timestamp_t committed = 0;
  for (int step = 0; step < 20000; step++) {
    if (entries.empty() || random() % 3 != 0) {
      auto timestamp = committed + random() % 10;
      watermark.AddTxn(timestamp);
      entries.push_back(timestamp);
      active.insert(timestamp);
    } else {
      size_t index = random() % entries.size();
      auto timestamp = entries[index];
      watermark.RemoveTxn(timestamp);
      active.erase(active.find(timestamp));
      entries[index] = entries.back();
      entries.pop_back();
    }
    if (random() % 7 == 0) {
      watermark.UpdateCommitTs(++committed);
    }
    ASSERT_EQ(watermark.GetWatermark(), active.empty() ? committed : *active.begin());
  }
  for (auto timestamp : entries) {
    watermark.RemoveTxn(timestamp);
  }
  EXPECT_EQ(watermark.GetWatermark(), committed);
}
TEST(TxnIndependentTest, ConcurrentReadOnlyTimestampPublication) {
  BusTubInstance bustub;
  std::mutex result_mutex;
  std::vector<timestamp_t> commits;
  commits.reserve(800);
  std::vector<std::thread> workers;
  workers.reserve(4);
  for (int worker = 0; worker < 4; worker++) {
    workers.emplace_back([&] {
      for (int iteration = 0; iteration < 200; iteration++) {
        auto *transaction = bustub.txn_manager_->Begin();
        auto read_timestamp = transaction->GetReadTs();
        EXPECT_TRUE(bustub.txn_manager_->Commit(transaction));
        EXPECT_GT(transaction->GetCommitTs(), read_timestamp);
        std::lock_guard lock(result_mutex);
        commits.push_back(transaction->GetCommitTs());
      }
    });
  }
  for (auto &worker : workers) {
    worker.join();
  }
  std::sort(commits.begin(), commits.end());
  ASSERT_EQ(commits.size(), 800);
  for (size_t index = 0; index < commits.size(); index++) {
    EXPECT_EQ(commits[index], index + 1);
  }
  EXPECT_EQ(bustub.txn_manager_->GetWatermark(), 800);
}
TEST(TxnIndependentTest, RandomUndoBeforeImageOracle) {
  Schema schema({Column("a", TypeId::INTEGER), Column("b", TypeId::INTEGER), Column("c", TypeId::INTEGER)});
  std::mt19937 random(445);
  auto make_tuple = [&]() {
    std::vector<Value> values;
    values.reserve(3);
    for (int column = 0; column < 3; column++) {
      values.push_back(random() % 4 == 0 ? ValueFactory::GetNullValueByType(TypeId::INTEGER)
                                         : ValueFactory::GetIntegerValue(static_cast<int32_t>(random() % 100)));
    }
    return Tuple(values, &schema);
  };
  for (int trial = 0; trial < 500; trial++) {
    auto original = make_tuple();
    auto current = make_tuple();
    auto undo = GenerateNewUndoLog(&schema, &original, &current, 7, UndoLink{});
    for (int update = 0; update < 8; update++) {
      auto next = make_tuple();
      auto previous_fields = undo.modified_fields_;
      undo = GenerateUpdatedUndoLog(&schema, &current, &next, undo);
      for (size_t column = 0; column < previous_fields.size(); column++) {
        EXPECT_TRUE(!previous_fields[column] || undo.modified_fields_[column]);
      }
      current = next;
      auto restored = ReconstructTuple(&schema, current, TupleMeta{8, false}, {undo});
      ASSERT_TRUE(restored.has_value());
      for (uint32_t column = 0; column < 3; column++) {
        EXPECT_TRUE(restored->GetValue(&schema, column).CompareExactlyEquals(original.GetValue(&schema, column)));
      }
    }
    undo = GenerateUpdatedUndoLog(&schema, &current, nullptr, undo);
    auto restored = ReconstructTuple(&schema, current, TupleMeta{8, true}, {undo});
    ASSERT_TRUE(restored.has_value());
    for (uint32_t column = 0; column < 3; column++) {
      EXPECT_TRUE(restored->GetValue(&schema, column).CompareExactlyEquals(original.GetValue(&schema, column)));
    }
  }
}
namespace {
class RowsWriter : public ResultWriter {
 public:
  void WriteCell(const std::string &cell) override { row_.push_back(cell); }
  void WriteHeaderCell(const std::string &cell) override {}
  void BeginHeader() override {}
  void EndHeader() override {}
  void BeginRow() override { row_.clear(); }
  void EndRow() override { rows_.push_back(row_); }
  void BeginTable(bool simplified_output) override {}
  void EndTable() override {}
  std::vector<std::vector<std::string>> rows_;

 private:
  std::vector<std::string> row_;
};
void ExpectSnapshot(BusTubInstance *database, Transaction *txn, const std::map<int, int> &expected) {
  RowsWriter writer;
  ASSERT_TRUE(database->ExecuteSqlTxn("SELECT k,v FROM oracle_versions ORDER BY k", writer, txn));
  std::vector<std::vector<std::string>> rows;
  rows.reserve(expected.size());
  for (const auto &[key, value] : expected) {
    rows.push_back({std::to_string(key), std::to_string(value)});
  }
  EXPECT_EQ(writer.rows_, rows);
  for (int key = 0; key < 16; key++) {
    RowsWriter point;
    ASSERT_TRUE(database->ExecuteSqlTxn("SELECT k,v FROM oracle_versions WHERE k=" + std::to_string(key), point, txn));
    auto entry = expected.find(key);
    if (entry == expected.end()) {
      EXPECT_TRUE(point.rows_.empty());
    } else {
      EXPECT_EQ(point.rows_,
                (std::vector<std::vector<std::string>>{{std::to_string(key), std::to_string(entry->second)}}));
    }
  }
}
}  // namespace
TEST(TxnIndependentTest, SnapshotHistoryAgainstMapWithAbortAndGarbageCollection) {
  BusTubInstance database;
  NoopWriter sink;
  ASSERT_TRUE(database.ExecuteSql("CREATE TABLE oracle_versions(k INT PRIMARY KEY, v INT)", sink));
  std::map<int, int> committed;
  std::vector<std::pair<Transaction *, std::map<int, int>>> readers;
  std::mt19937 random(4445);
  for (int iteration = 0; iteration < 100; iteration++) {
    if (iteration % 10 == 0) {
      readers.emplace_back(database.txn_manager_->Begin(), committed);
    }
    auto *writer = database.txn_manager_->Begin();
    auto candidate = committed;
    int key = static_cast<int>(random() % 16);
    int value = static_cast<int>(random() % 10000);
    std::string sql;
    if (candidate.count(key) == 0) {
      sql = "INSERT INTO oracle_versions VALUES (" + std::to_string(key) + "," + std::to_string(value) + ")";
      candidate[key] = value;
    } else if (iteration % 3 == 0) {
      sql = "DELETE FROM oracle_versions WHERE k=" + std::to_string(key);
      candidate.erase(key);
    } else {
      sql = "UPDATE oracle_versions SET v=" + std::to_string(value) + " WHERE k=" + std::to_string(key);
      candidate[key] = value;
    }
    ASSERT_TRUE(database.ExecuteSqlTxn(sql, sink, writer));
    ExpectSnapshot(&database, writer, candidate);
    if (iteration % 7 == 0) {
      database.txn_manager_->Abort(writer);
    } else {
      ASSERT_TRUE(database.txn_manager_->Commit(writer));
      committed = candidate;
    }
    if (iteration % 10 == 9) {
      database.txn_manager_->GarbageCollection();
      for (const auto &[reader, expected] : readers) {
        ExpectSnapshot(&database, reader, expected);
      }
    }
  }
  auto *latest = database.txn_manager_->Begin();
  ExpectSnapshot(&database, latest, committed);
  ASSERT_TRUE(database.txn_manager_->Commit(latest));
  for (const auto &[reader, expected] : readers) {
    ASSERT_TRUE(database.txn_manager_->Commit(reader));
  }
  database.txn_manager_->GarbageCollection();
}
}  // namespace bustub
