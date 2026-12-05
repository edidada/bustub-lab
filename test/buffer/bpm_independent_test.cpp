#include <chrono>  // NOLINT
#include <cstdio>
#include <cstring>
#include <future>  // NOLINT
#include <random>
#include <thread>  // NOLINT
#include <vector>

#include "buffer/buffer_pool_manager.h"
#include "gtest/gtest.h"
#include "storage/disk/disk_manager_memory.h"

namespace bustub {
TEST(BpmIndependent, DirtyEvictionPersistence) {
  DiskManagerUnlimitedMemory disk;
  BufferPoolManager pool(4, &disk);
  std::vector<page_id_t> pages;
  std::vector<uint64_t> expected(64, 0);
  for (size_t i = 0; i < expected.size(); i++) {
    auto page = pool.NewPage();
    pages.push_back(page);
    auto guard = pool.WritePage(page);
    std::memcpy(guard.GetDataMut(), &expected[i], sizeof(uint64_t));
  }
  std::mt19937 random(154451);
  for (size_t step = 0; step < 4000; step++) {
    auto index = random() % pages.size();
    if (random() % 2 == 0) {
      auto guard = pool.WritePage(pages[index]);
      expected[index]++;
      std::memcpy(guard.GetDataMut(), &expected[index], sizeof(uint64_t));
    } else {
      auto guard = pool.ReadPage(pages[index]);
      uint64_t actual = 0;
      std::memcpy(&actual, guard.GetData(), sizeof(uint64_t));
      ASSERT_EQ(actual, expected[index]);
    }
  }
  pool.FlushAllPages();
  for (size_t i = 0; i < pages.size(); i++) {
    auto guard = pool.ReadPage(pages[i]);
    uint64_t actual = 0;
    std::memcpy(&actual, guard.GetData(), sizeof(uint64_t));
    ASSERT_EQ(actual, expected[i]);
  }
}

TEST(BpmIndependent, FlushDoesNotHoldPoolWhileWaitingForWriter) {
  DiskManagerUnlimitedMemory disk;
  BufferPoolManager pool(2, &disk);
  auto page = pool.NewPage();
  auto writer = pool.WritePage(page);
  std::snprintf(writer.GetDataMut(), BUSTUB_PAGE_SIZE, "%s", "persistent");
  std::promise<void> started;
  auto ready = started.get_future();
  auto flushing = std::async(std::launch::async, [&] {
    started.set_value();
    return pool.FlushPage(page);
  });
  ready.wait();
  // Let flush reach the page latch while this thread owns the write guard.
  EXPECT_EQ(flushing.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
  writer.Flush();
  writer.Drop();
  ASSERT_EQ(flushing.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  ASSERT_TRUE(flushing.get());
  ASSERT_FALSE(pool.FlushPage(99999));
  ASSERT_EQ(pool.GetPinCount(page), 0);
}
}  // namespace bustub
