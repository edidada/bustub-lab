#include <map>
#include <random>
#include <vector>

#include "buffer/buffer_pool_manager.h"
#include "gtest/gtest.h"
#include "storage/disk/disk_manager_memory.h"
#include "storage/index/b_plus_tree.h"
#include "test_util.h"  // NOLINT

namespace bustub {
template <int Tombs>
void CheckRandomHistory() {
  auto schema = ParseCreateStatement("a bigint");
  GenericComparator<8> comparator(schema.get());
  DiskManagerUnlimitedMemory disk;
  BufferPoolManager bpm(32, &disk);
  auto header = bpm.NewPage();
  BPlusTree<GenericKey<8>, RID, GenericComparator<8>, Tombs> tree("oracle", header, &bpm, comparator, 5, 4);
  std::map<int64_t, uint32_t> expected;
  std::mt19937 random(15445 + Tombs);
  for (int step = 0; step < 12000; step++) {
    int64_t value = random() % 200;
    GenericKey<8> key;
    key.SetFromInteger(value);
    if (random() % 2 == 0) {
      bool inserted = expected.emplace(value, step).second;
      ASSERT_EQ(tree.Insert(key, RID(0, step)), inserted) << step;
    } else {
      expected.erase(value);
      tree.Remove(key);
    }
    std::vector<RID> result;
    ASSERT_EQ(tree.GetValue(key, &result), expected.count(value) != 0) << step;
    if (!result.empty()) {
      ASSERT_EQ(result.front().GetSlotNum(), expected.at(value));
    }
    if (step % 31 == 0) {
      auto expected_it = expected.begin();
      for (auto it = tree.Begin(); it != tree.End(); ++it) {
        ASSERT_NE(expected_it, expected.end()) << step;
        ASSERT_EQ((*it).first.GetAsInteger(), expected_it->first) << step;
        ASSERT_EQ((*it).second.GetSlotNum(), expected_it->second) << step;
        ++expected_it;
      }
      ASSERT_EQ(expected_it, expected.end()) << step;
    }
  }
  for (auto [value, slot] : expected) {
    GenericKey<8> key;
    key.SetFromInteger(value);
    tree.Remove(key);
  }
  ASSERT_TRUE(tree.Begin().IsEnd());
}
TEST(BPlusTreeIndependent, RandomNoTombs) { CheckRandomHistory<0>(); }
TEST(BPlusTreeIndependent, RandomOneTomb) { CheckRandomHistory<1>(); }
TEST(BPlusTreeIndependent, RandomTwoTombs) { CheckRandomHistory<2>(); }
TEST(BPlusTreeIndependent, RandomThreeTombs) { CheckRandomHistory<3>(); }
}  // namespace bustub
