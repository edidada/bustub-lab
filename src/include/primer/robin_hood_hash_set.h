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

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>  // NOLINT
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>  // NOLINT
#include <utility>
#include <vector>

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
    mutable std::mutex latch_;
    std::optional<KeyType> key_;
    bool used_{false};
    size_t distance_{0};
  };
  // Hold the entire probe chain through the first virgin bucket. Circular
  // acquisitions use try_lock and retry, so wrapped chains cannot deadlock.
  auto LockChain(size_t home) const -> std::vector<std::unique_lock<std::mutex>>;
  auto FindLocked(const KeyType &key, size_t home, size_t length) const -> size_t;
  struct alignas(64) CountShard {
    std::atomic<size_t> value_{0};
  };
  std::array<CountShard, 64> counts_{};
  std::unique_ptr<Bucket[]> buckets_;
  size_t capacity_{0};
  Hash hasher_;
  KeyEqual key_equal_;
};

template <typename K, typename H, typename E>
RobinHoodHashSet<K, H, E>::RobinHoodHashSet(size_t capacity, H hasher, E key_equal)
    : capacity_(capacity), hasher_(std::move(hasher)), key_equal_(std::move(key_equal)) {
  if (capacity == 0) {
    throw std::invalid_argument("capacity must be nonzero");
  }
  buckets_ = std::make_unique<Bucket[]>(capacity);
}

template <typename K, typename H, typename E>
RobinHoodHashSet<K, H, E>::RobinHoodHashSet(RobinHoodHashSet &&other) noexcept
    : buckets_(std::move(other.buckets_)),
      capacity_(std::exchange(other.capacity_, 0)),
      hasher_(std::move(other.hasher_)),
      key_equal_(std::move(other.key_equal_)) {
  for (size_t i = 0; i < counts_.size(); i++) {
    counts_[i].value_.store(other.counts_[i].value_.exchange(0));
  }
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::operator=(RobinHoodHashSet &&other) noexcept -> RobinHoodHashSet & {
  if (this != &other) {
    buckets_ = std::move(other.buckets_);
    capacity_ = std::exchange(other.capacity_, 0);
    for (size_t i = 0; i < counts_.size(); i++) {
      counts_[i].value_.store(other.counts_[i].value_.exchange(0));
    }
    hasher_ = std::move(other.hasher_);
    key_equal_ = std::move(other.key_equal_);
  }
  return *this;
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::LockChain(size_t home) const -> std::vector<std::unique_lock<std::mutex>> {
  std::vector<std::unique_lock<std::mutex>> locks;
  locks.reserve(8);
  for (;;) {
    bool retry = false;
    for (size_t step = 0; step < capacity_; step++) {
      auto &bucket = buckets_[(home + step) % capacity_];
      std::unique_lock lock(bucket.latch_, std::try_to_lock);
      if (!lock.owns_lock()) {
        retry = true;
        break;
      }
      locks.push_back(std::move(lock));
      if (!bucket.used_) {
        break;
      }
    }
    if (!retry) {
      return locks;
    }
    locks.clear();
    std::this_thread::yield();
  }
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::FindLocked(const K &key, size_t home, size_t length) const -> size_t {
  for (size_t step = 0; step < length; step++) {
    size_t index = (home + step) % capacity_;
    if (buckets_[index].key_ && key_equal_(*buckets_[index].key_, key)) {
      return index;
    }
  }
  return capacity_;
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::Insert(const K &key) -> bool {
  if (capacity_ == 0) {
    return false;
  }
  size_t home = hasher_(key) % capacity_;
  {
    std::lock_guard lock(buckets_[home].latch_);
    auto &bucket = buckets_[home];
    // A virgin home bucket cannot hide a duplicate farther down the chain.
    // This common case needs neither a probe-chain allocation nor extra latches.
    if (!bucket.used_) {
      bucket.key_ = key;
      bucket.used_ = true;
      bucket.distance_ = 0;
      counts_[home % counts_.size()].value_.fetch_add(1, std::memory_order_relaxed);
      return true;
    }
    if (bucket.key_ && key_equal_(*bucket.key_, key)) {
      bucket.key_ = key;
      return true;
    }
  }
  auto locks = LockChain(home);
  size_t existing = FindLocked(key, home, locks.size());
  if (existing != capacity_) {
    buckets_[existing].key_ = key;
    return true;
  }
  // A full chain can still contain tombstones. Check before displacing keys,
  // so failure never loses an existing entry.
  bool available = false;
  for (size_t step = 0; step < locks.size(); step++) {
    available |= !buckets_[(home + step) % capacity_].key_.has_value();
  }
  if (!available) {
    return false;
  }
  K pending = key;
  size_t distance = 0;
  for (size_t step = 0; step < locks.size(); step++, distance++) {
    auto &bucket = buckets_[(home + step) % capacity_];
    if (!bucket.key_) {
      bucket.key_ = std::move(pending);
      bucket.used_ = true;
      bucket.distance_ = distance;
      counts_[home % counts_.size()].value_.fetch_add(1, std::memory_order_relaxed);
      return true;
    }
    if (distance > bucket.distance_) {
      std::swap(pending, *bucket.key_);
      std::swap(distance, bucket.distance_);
    }
  }
  return false;
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::Remove(const K &key) -> bool {
  if (capacity_ == 0) {
    return false;
  }
  size_t home = hasher_(key) % capacity_;
  auto locks = LockChain(home);
  size_t index = FindLocked(key, home, locks.size());
  if (index == capacity_) {
    return false;
  }
  buckets_[index].key_.reset();
  counts_[home % counts_.size()].value_.fetch_sub(1, std::memory_order_relaxed);
  return true;
}

template <typename K, typename H, typename E>
void RobinHoodHashSet<K, H, E>::Clear() {
  std::vector<std::unique_lock<std::mutex>> locks;
  for (size_t i = 0; i < capacity_; i++) {
    locks.emplace_back(buckets_[i].latch_);
  }
  for (size_t i = 0; i < capacity_; i++) {
    buckets_[i].key_.reset();
    buckets_[i].used_ = false;
    buckets_[i].distance_ = 0;
  }
  for (auto &count : counts_) {
    count.value_.store(0);
  }
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::Contains(const K &key) const -> bool {
  return GetBucket(key) != capacity_;
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::GetBucket(const K &key) const -> size_t {
  if (capacity_ == 0) {
    return 0;
  }
  size_t home = hasher_(key) % capacity_;
  auto locks = LockChain(home);
  return FindLocked(key, home, locks.size());
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::Size() const -> size_t {
  // A snapshot across counters must not combine different membership states.
  std::vector<std::unique_lock<std::mutex>> locks;
  for (size_t i = 0; i < capacity_; i++) {
    locks.emplace_back(buckets_[i].latch_);
  }
  size_t size = 0;
  for (const auto &count : counts_) {
    size += count.value_.load(std::memory_order_relaxed);
  }
  return size;
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::Capacity() const -> size_t {
  return capacity_;
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::LoadFactor() const -> double {
  return capacity_ == 0 ? 0.0 : static_cast<double>(Size()) / capacity_;
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::MaxProbeDistance() const -> size_t {
  std::vector<std::unique_lock<std::mutex>> locks;
  for (size_t i = 0; i < capacity_; i++) {
    locks.emplace_back(buckets_[i].latch_);
  }
  size_t maximum = 0;
  for (size_t i = 0; i < capacity_; i++) {
    if (buckets_[i].key_) {
      maximum = std::max(maximum, buckets_[i].distance_);
    }
  }
  return maximum;
}

}  // namespace bustub
