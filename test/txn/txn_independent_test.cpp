#include <algorithm>
#include <mutex>  // NOLINT
#include <random>
#include <set>
#include <thread>  // NOLINT
#include <vector>
#include "common/bustub_instance.h"
#include "concurrency/watermark.h"
#include "gtest/gtest.h"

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
}  // namespace bustub
