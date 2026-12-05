//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// robin_hood_hash_set.h
//
// Identification: src/include/primer/robin_hood_hash_set.h
//
// Copyright (c) 2015-2026, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>  // NOLINT
#include <memory>
#include <optional>
#include <vector>
#include <string>
#include <utility>

#include "common/util/hash_util.h"

namespace bustub {

/** Avalanches a deterministic key value so power-of-two capacities use entropy from every hash bit. */
inline auto MixRobinHoodHash(uint64_t hash) -> size_t {
  hash ^= hash >> 33U;
  hash *= 0xff51afd7ed558ccdULL;
  hash ^= hash >> 33U;
  hash *= 0xc4ceb9fe1a85ec53ULL;
  return hash ^ (hash >> 33U);
}

/** Deterministic key hash for supported types; strings hash their bytes through HashUtil before mixing. */
template <typename KeyType>
struct RobinHoodHash;

template <>
struct RobinHoodHash<int> {
  auto operator()(int key) const -> size_t {
    return static_cast<size_t>(static_cast<uint64_t>(static_cast<int64_t>(key)) * 0x9e3779b97f4a7c15ULL);
  }
};

template <>
struct RobinHoodHash<int64_t> {
  auto operator()(int64_t key) const -> size_t {
    return static_cast<size_t>(static_cast<uint64_t>(key) * 0x9e3779b97f4a7c15ULL);
  }
};

template <>
struct RobinHoodHash<std::string> {
  auto operator()(const std::string &key) const -> size_t {
    return MixRobinHoodHash(HashUtil::HashBytes(key.data(), key.size()));
  }
};

/** A fixed-capacity, concurrent hash set using Robin Hood open addressing. */
template <typename KeyType, typename Hash = RobinHoodHash<KeyType>, typename KeyEqual = std::equal_to<KeyType>>
class RobinHoodHashSet {
 public:
  explicit RobinHoodHashSet(size_t capacity, Hash hasher = Hash{}, KeyEqual key_equal = KeyEqual{});

  RobinHoodHashSet() = delete;
  RobinHoodHashSet(const RobinHoodHashSet &) = delete;
  auto operator=(const RobinHoodHashSet &) -> RobinHoodHashSet & = delete;

  RobinHoodHashSet(RobinHoodHashSet &&other) noexcept;
  auto operator=(RobinHoodHashSet &&other) noexcept -> RobinHoodHashSet &;

  /** @return true when a key is inserted or an existing equal key is replaced, false when full. */
  auto Insert(const KeyType &key) -> bool;
  /** @return true if key was present and was marked deleted. */
  auto Remove(const KeyType &key) -> bool;
  void Clear();

  auto Contains(const KeyType &key) const -> bool;
  auto GetBucket(const KeyType &key) const -> size_t;
  auto Size() const -> size_t;
  auto Capacity() const -> size_t;
  auto BucketCount() const -> size_t { return Capacity(); }
  auto LoadFactor() const -> double;
  auto MaxProbeDistance() const -> size_t;

 private:
  struct Bucket {
    mutable std::mutex latch;
    std::optional<KeyType> key;
    bool used{false};
    size_t distance{0};
  };
  // Hold the entire probe chain through the first virgin bucket. Circular
  // acquisitions use try_lock and retry, so wrapped chains cannot deadlock.
  auto LockChain(size_t home) const -> std::vector<std::unique_lock<std::mutex>>;
  auto FindLocked(const KeyType &key, size_t home, size_t length) const -> size_t;
  std::unique_ptr<Bucket[]> buckets_;
  size_t capacity_{0};
  std::atomic<size_t> size_{0};
  Hash hasher_;
  KeyEqual key_equal_;
};

}  // namespace bustub
