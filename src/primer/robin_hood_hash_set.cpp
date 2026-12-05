#include "primer/robin_hood_hash_set.h"

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <thread>  // NOLINT

namespace bustub {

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
    : buckets_(std::move(other.buckets_)), capacity_(std::exchange(other.capacity_, 0)),
      size_(other.size_.exchange(0)), hasher_(std::move(other.hasher_)), key_equal_(std::move(other.key_equal_)) {}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::operator=(RobinHoodHashSet &&other) noexcept -> RobinHoodHashSet & {
  if (this != &other) {
    buckets_ = std::move(other.buckets_);
    capacity_ = std::exchange(other.capacity_, 0);
    size_.store(other.size_.exchange(0));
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
      std::unique_lock lock(bucket.latch, std::try_to_lock);
      if (!lock.owns_lock()) {
        retry = true;
        break;
      }
      locks.push_back(std::move(lock));
      if (!bucket.used) {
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
    if (buckets_[index].key && key_equal_(*buckets_[index].key, key)) {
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
  auto locks = LockChain(home);
  size_t existing = FindLocked(key, home, locks.size());
  if (existing != capacity_) {
    buckets_[existing].key = key;
    return true;
  }
  // A full chain can still contain tombstones. Check before displacing keys,
  // so failure never loses an existing entry.
  bool available = false;
  for (size_t step = 0; step < locks.size(); step++) {
    available |= !buckets_[(home + step) % capacity_].key.has_value();
  }
  if (!available) {
    return false;
  }
  K pending = key;
  size_t distance = 0;
  for (size_t step = 0; step < locks.size(); step++, distance++) {
    auto &bucket = buckets_[(home + step) % capacity_];
    if (!bucket.key) {
      bucket.key = std::move(pending);
      bucket.used = true;
      bucket.distance = distance;
      size_.fetch_add(1, std::memory_order_relaxed);
      return true;
    }
    if (distance > bucket.distance) {
      std::swap(pending, *bucket.key);
      std::swap(distance, bucket.distance);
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
  buckets_[index].key.reset();
  size_.fetch_sub(1, std::memory_order_relaxed);
  return true;
}

template <typename K, typename H, typename E>
void RobinHoodHashSet<K, H, E>::Clear() {
  std::vector<std::unique_lock<std::mutex>> locks;
  for (size_t i = 0; i < capacity_; i++) {
    locks.emplace_back(buckets_[i].latch);
  }
  for (size_t i = 0; i < capacity_; i++) {
    buckets_[i].key.reset();
    buckets_[i].used = false;
    buckets_[i].distance = 0;
  }
  size_.store(0);
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::Contains(const K &key) const -> bool { return GetBucket(key) != capacity_; }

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
auto RobinHoodHashSet<K, H, E>::Size() const -> size_t { return size_.load(std::memory_order_relaxed); }

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::Capacity() const -> size_t { return capacity_; }

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::LoadFactor() const -> double {
  return capacity_ == 0 ? 0.0 : static_cast<double>(Size()) / capacity_;
}

template <typename K, typename H, typename E>
auto RobinHoodHashSet<K, H, E>::MaxProbeDistance() const -> size_t {
  std::vector<std::unique_lock<std::mutex>> locks;
  for (size_t i = 0; i < capacity_; i++) {
    locks.emplace_back(buckets_[i].latch);
  }
  size_t maximum = 0;
  for (size_t i = 0; i < capacity_; i++) {
    if (buckets_[i].key) {
      maximum = std::max(maximum, buckets_[i].distance);
    }
  }
  return maximum;
}

template class RobinHoodHashSet<int>;
template class RobinHoodHashSet<int64_t>;
template class RobinHoodHashSet<std::string>;
}  // namespace bustub
