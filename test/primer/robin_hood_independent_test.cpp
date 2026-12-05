#include "primer/robin_hood_hash_set.h"

#include <random>
#include <set>
#include <string>

#include "gtest/gtest.h"

namespace bustub {
struct ConstantHash {
  auto operator()(int value) const -> size_t { return 3; }
};

TEST(RobinHoodIndependent, CollisionModel) {
  RobinHoodHashSet<int, ConstantHash> table(17);
  std::set<int> model;
  std::mt19937 random(186445);
  for (size_t step = 0; step < 30000; step++) {
    int key = static_cast<int>(random() % 31);
    switch (random() % 4) {
      case 0: {
        bool expected = model.count(key) != 0 || model.size() < 17;
        ASSERT_EQ(table.Insert(key), expected);
        if (expected) {
          model.insert(key);
        }
        break;
      }
      case 1:
        ASSERT_EQ(table.Remove(key), model.erase(key) != 0);
        break;
      case 2:
        ASSERT_EQ(table.Contains(key), model.count(key) != 0);
        break;
      default:
        if (step % 97 == 0) {
          table.Clear();
          model.clear();
        }
    }
    ASSERT_EQ(table.Size(), model.size());
    for (int value = 0; value < 31; value++) {
      ASSERT_EQ(table.Contains(value), model.count(value) != 0);
    }
  }
}

struct DecadeHash {
  auto operator()(int value) const -> size_t { return value / 10; }
};
struct DecadeEqual {
  auto operator()(int left, int right) const -> bool { return left / 10 == right / 10; }
};
TEST(RobinHoodIndependent, CustomEqualityAndMove) {
  RobinHoodHashSet<int, DecadeHash, DecadeEqual> table(3);
  ASSERT_TRUE(table.Insert(11));
  ASSERT_TRUE(table.Insert(19));
  ASSERT_EQ(table.Size(), 1);
  ASSERT_TRUE(table.Contains(10));
  ASSERT_TRUE(table.Remove(15));
  ASSERT_TRUE(table.Insert(21));
  auto moved = std::move(table);
  table.Clear();
  ASSERT_FALSE(table.Contains(21));
  ASSERT_FALSE(table.Insert(1));
  ASSERT_FALSE(table.Remove(1));
  ASSERT_DOUBLE_EQ(table.LoadFactor(), 0);
  ASSERT_TRUE(moved.Contains(29));
  auto *alias = &moved;
  moved = std::move(*alias);
  ASSERT_TRUE(moved.Contains(20));
}
}  // namespace bustub
