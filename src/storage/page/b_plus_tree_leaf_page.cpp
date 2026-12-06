//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// b_plus_tree_leaf_page.cpp
//
// Identification: src/storage/page/b_plus_tree_leaf_page.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <algorithm>
#include <sstream>
#include <vector>

#include "common/exception.h"
#include "common/rid.h"
#include "storage/page/b_plus_tree_leaf_page.h"

namespace bustub {

/*****************************************************************************
 * HELPER METHODS AND UTILITIES
 *****************************************************************************/

/**
 * @brief Init method after creating a new leaf page
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::Init(int max_size) {
  SetPageType(IndexPageType::LEAF_PAGE);
  SetMaxSize(std::min(max_size, static_cast<int>(LEAF_PAGE_SLOT_CNT)));
  SetSize(0);
  next_page_id_ = INVALID_PAGE_ID;
  num_tombstones_ = 0;
}

/**
 * @brief Helper function for fetching tombstones of a page.
 * @return The keys with pending deletes in this page in order of recency (oldest at front).
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto B_PLUS_TREE_LEAF_PAGE_TYPE::GetTombstones() const -> std::vector<KeyType> {
  std::vector<KeyType> result;
  for (size_t i = 0; i < num_tombstones_; i++) {
    result.push_back(key_array_[tombstones_[i]]);
  }
  return result;
}

/**
 * Helper methods to set/get next page id
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto B_PLUS_TREE_LEAF_PAGE_TYPE::GetNextPageId() const -> page_id_t { return next_page_id_; }

FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::SetNextPageId(page_id_t next_page_id) { next_page_id_ = next_page_id; }

/*
 * Helper method to find and return the key associated with input "index" (a.k.a
 * array offset)
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto B_PLUS_TREE_LEAF_PAGE_TYPE::KeyAt(int index) const -> KeyType { return key_array_[index]; }

FULL_INDEX_TEMPLATE_ARGUMENTS
auto B_PLUS_TREE_LEAF_PAGE_TYPE::ValueAt(int index) const -> ValueType { return rid_array_[index]; }

FULL_INDEX_TEMPLATE_ARGUMENTS
auto B_PLUS_TREE_LEAF_PAGE_TYPE::KeyRefAt(int index) const -> const KeyType & { return key_array_[index]; }

FULL_INDEX_TEMPLATE_ARGUMENTS
auto B_PLUS_TREE_LEAF_PAGE_TYPE::ValueRefAt(int index) const -> const ValueType & { return rid_array_[index]; }

FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::InsertAt(int index, const KeyType &key, const ValueType &value) {
  const int n = GetSize();
  for (int i = n; i > index; i--) {
    key_array_[i] = key_array_[i - 1];
    rid_array_[i] = rid_array_[i - 1];
  }
  key_array_[index] = key;
  rid_array_[index] = value;
  // Entries after the insertion point shift right by one, so do their tombstones.
  for (size_t i = 0; i < num_tombstones_; i++) {
    if (static_cast<int>(tombstones_[i]) >= index) {
      tombstones_[i]++;
    }
  }
  SetSize(n + 1);
}

FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::RemoveAt(int index) {
  const int n = GetSize();
  ClearTombstone(index);
  for (int i = index; i + 1 < n; i++) {
    key_array_[i] = key_array_[i + 1];
    rid_array_[i] = rid_array_[i + 1];
  }
  for (size_t i = 0; i < num_tombstones_; i++) {
    if (static_cast<int>(tombstones_[i]) > index) {
      tombstones_[i]--;
    }
  }
  SetSize(n - 1);
}

FULL_INDEX_TEMPLATE_ARGUMENTS
auto B_PLUS_TREE_LEAF_PAGE_TYPE::IsTombstone(int index) const -> bool {
  for (size_t i = 0; i < num_tombstones_; i++) {
    if (static_cast<int>(tombstones_[i]) == index) {
      return true;
    }
  }
  return false;
}

FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::AddTombstone(int index) {
  if constexpr (LEAF_PAGE_TOMB_CNT == 0) {
    RemoveAt(index);
  } else {
    if (IsTombstone(index)) {
      return;
    }
    if (num_tombstones_ == LEAF_PAGE_TOMB_CNT) {
      int oldest = static_cast<int>(tombstones_[0]);
      ClearTombstone(oldest);
      RemoveAt(oldest);
      if (index > oldest) {
        index--;
      }
    }
    tombstones_[num_tombstones_++] = static_cast<size_t>(index);
  }
}

FULL_INDEX_TEMPLATE_ARGUMENTS
auto B_PLUS_TREE_LEAF_PAGE_TYPE::CanAddTombstone() const -> bool {
  return num_tombstones_ < static_cast<size_t>(LEAF_PAGE_TOMB_CNT);
}

FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::ClearTombstone(int index) {
  size_t out = 0;
  for (size_t i = 0; i < num_tombstones_; i++) {
    if (static_cast<int>(tombstones_[i]) != index) {
      tombstones_[out++] = tombstones_[i];
    }
  }
  num_tombstones_ = out;
}

FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::SetValueAt(int index, const ValueType &value) { rid_array_[index] = value; }

FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::PurgeTombstones() {
  if (num_tombstones_ == 0) {
    return;
  }
  std::vector<int> indexes;
  indexes.reserve(num_tombstones_);
  for (size_t i = 0; i < num_tombstones_; i++) {
    indexes.push_back(static_cast<int>(tombstones_[i]));
  }
  num_tombstones_ = 0;
  std::sort(indexes.begin(), indexes.end(), std::greater<>());
  for (auto index : indexes) {
    RemoveAt(index);
  }
}

FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::ImportTombstones(std::vector<size_t> tombs) {
  num_tombstones_ = 0;
  while (tombs.size() > static_cast<size_t>(LEAF_PAGE_TOMB_CNT)) {
    size_t oldest = tombs.front();
    tombs.erase(tombs.begin());
    RemoveAt(static_cast<int>(oldest));
    for (auto &index : tombs) {
      if (index > oldest) {
        index--;
      }
    }
  }
  for (auto index : tombs) {
    tombstones_[num_tombstones_++] = index;
  }
}

FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::MoveEntriesTo(BPlusTreeLeafPage *that, int start) {
  size_t offset = that->GetSize();
  std::vector<size_t> combined(that->tombstones_, that->tombstones_ + that->num_tombstones_);
  std::vector<size_t> retained;
  for (size_t i = 0; i < num_tombstones_; i++) {
    if (tombstones_[i] >= static_cast<size_t>(start)) {
      combined.push_back(offset + tombstones_[i] - start);
    } else {
      retained.push_back(tombstones_[i]);
    }
  }
  for (int i = start; i < GetSize(); i++) {
    that->InsertAt(that->GetSize(), key_array_[i], rid_array_[i]);
  }
  SetSize(start);
  ImportTombstones(std::move(retained));
  that->ImportTombstones(std::move(combined));
}

FULL_INDEX_TEMPLATE_ARGUMENTS
void B_PLUS_TREE_LEAF_PAGE_TYPE::MoveOneTo(BPlusTreeLeafPage *that, int index, int destination) {
  auto key = KeyAt(index);
  auto value = ValueAt(index);
  bool deleted = IsTombstone(index);
  RemoveAt(index);
  that->InsertAt(destination, key, value);
  if (deleted) {
    that->AddTombstone(destination);
  }
}

FULL_INDEX_TEMPLATE_ARGUMENTS
auto B_PLUS_TREE_LEAF_PAGE_TYPE::SplitInsertTo(BPlusTreeLeafPage *that, int index, const KeyType &key,
                                               const ValueType &value) -> KeyType {
  std::vector<std::pair<KeyType, ValueType>> entries;
  entries.reserve(GetSize() + 1);
  for (int i = 0; i < GetSize(); i++) {
    entries.emplace_back(KeyAt(i), ValueAt(i));
  }
  entries.insert(entries.begin() + index, {key, value});
  std::vector<size_t> left_tombs;
  std::vector<size_t> right_tombs;
  size_t middle = entries.size() / 2;
  for (size_t i = 0; i < num_tombstones_; i++) {
    size_t position = tombstones_[i] + (tombstones_[i] >= static_cast<size_t>(index) ? 1 : 0);
    if (position < middle) {
      left_tombs.push_back(position);
    } else {
      right_tombs.push_back(position - middle);
    }
  }
  num_tombstones_ = 0;
  SetSize(0);
  for (size_t i = 0; i < entries.size(); i++) {
    auto *target = i < middle ? this : that;
    target->InsertAt(target->GetSize(), entries[i].first, entries[i].second);
  }
  ImportTombstones(std::move(left_tombs));
  that->ImportTombstones(std::move(right_tombs));
  return that->KeyAt(0);
}

template class BPlusTreeLeafPage<GenericKey<4>, RID, GenericComparator<4>>;

template class BPlusTreeLeafPage<GenericKey<8>, RID, GenericComparator<8>>;
template class BPlusTreeLeafPage<GenericKey<8>, RID, GenericComparator<8>, 3>;
template class BPlusTreeLeafPage<GenericKey<8>, RID, GenericComparator<8>, 2>;
template class BPlusTreeLeafPage<GenericKey<8>, RID, GenericComparator<8>, 1>;
template class BPlusTreeLeafPage<GenericKey<8>, RID, GenericComparator<8>, -1>;

template class BPlusTreeLeafPage<GenericKey<16>, RID, GenericComparator<16>>;

template class BPlusTreeLeafPage<GenericKey<32>, RID, GenericComparator<32>>;

template class BPlusTreeLeafPage<GenericKey<64>, RID, GenericComparator<64>>;
}  // namespace bustub
