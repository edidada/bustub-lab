//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// b_plus_tree.cpp
//
// Identification: src/storage/index/b_plus_tree.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "storage/index/b_plus_tree.h"
#include <optional>
#include <utility>
#include "buffer/traced_buffer_pool_manager.h"
#include "storage/index/b_plus_tree_debug.h"

namespace bustub {

namespace {

/** @brief Index of the first entry whose key is >= `key` (tombstoned entries included). */
template <typename LeafPage, typename KeyType, typename KeyComparator>
auto LeafLowerBound(const LeafPage *leaf, const KeyType &key, const KeyComparator &comparator) -> int {
  int low = 0;
  int high = leaf->GetSize();
  while (low < high) {
    int middle = low + (high - low) / 2;
    if (comparator(leaf->KeyAt(middle), key) < 0) {
      low = middle + 1;
    } else {
      high = middle;
    }
  }
  return low;
}

/** @brief Index of the child of an internal page whose subtree may contain `key`. */
template <typename InternalPage, typename KeyType, typename KeyComparator>
auto ChildIndex(const InternalPage *page, const KeyType &key, const KeyComparator &comparator) -> int {
  int low = 1;
  int high = page->GetSize();
  while (low < high) {
    int middle = low + (high - low) / 2;
    if (comparator(key, page->KeyAt(middle)) >= 0) {
      low = middle + 1;
    } else {
      high = middle;
    }
  }
  return low - 1;
}

/** Acquire only the leaf for writing, keeping its parent read-latched during the upgrade. */
template <typename InternalPage, typename KeyType, typename KeyComparator>
auto OptimisticLeaf(const std::shared_ptr<TracedBufferPoolManager> &bpm, page_id_t header_id, const KeyType &key,
                    const KeyComparator &comparator) -> std::optional<WritePageGuard> {
  auto parent = bpm->ReadPage(header_id);
  auto root = parent.As<BPlusTreeHeaderPage>()->root_page_id_;
  if (root == INVALID_PAGE_ID) {
    return std::nullopt;
  }
  auto current = bpm->ReadPage(root);
  while (!current.template As<BPlusTreePage>()->IsLeafPage()) {
    parent = std::move(current);
    auto *internal = parent.template As<InternalPage>();
    current = bpm->ReadPage(internal->ValueAt(ChildIndex(internal, key, comparator)));
  }
  auto leaf_id = current.GetPageId();
  current.Drop();
  return bpm->WritePage(leaf_id);
}

}  // namespace

FULL_INDEX_TEMPLATE_ARGUMENTS
BPLUSTREE_TYPE::BPlusTree(std::string name, page_id_t header_page_id, BufferPoolManager *buffer_pool_manager,
                          const KeyComparator &comparator, int leaf_max_size, int internal_max_size)
    : bpm_(std::make_shared<TracedBufferPoolManager>(buffer_pool_manager)),
      index_name_(std::move(name)),
      comparator_(std::move(comparator)),
      leaf_max_size_(leaf_max_size),
      internal_max_size_(internal_max_size),
      header_page_id_(header_page_id) {
  WritePageGuard guard = bpm_->WritePage(header_page_id_);
  auto root_page = guard.AsMut<BPlusTreeHeaderPage>();
  root_page->root_page_id_ = INVALID_PAGE_ID;
}

/**
 * @brief Helper function to decide whether current b+tree is empty
 * @return Returns true if this B+ tree has no keys and values.
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::IsEmpty() const -> bool {
  auto header = bpm_->ReadPage(header_page_id_);
  auto root = header.As<BPlusTreeHeaderPage>()->root_page_id_;
  if (root == INVALID_PAGE_ID) {
    return true;
  }
  auto scan = [&](auto &&self, page_id_t id) -> bool {
    auto guard = bpm_->ReadPage(id);
    if (guard.template As<BPlusTreePage>()->IsLeafPage()) {
      auto *leaf = guard.template As<LeafPage>();
      return static_cast<size_t>(leaf->GetSize()) == leaf->GetTombstones().size();
    }
    auto *internal = guard.template As<InternalPage>();
    for (int i = 0; i < internal->GetSize(); i++) {
      if (!self(self, internal->ValueAt(i))) {
        return false;
      }
    }
    return true;
  };
  return scan(scan, root);
}

/*****************************************************************************
 * SEARCH
 *****************************************************************************/
/**
 * @brief Return the only value that associated with input key
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::GetValue(const KeyType &key, std::vector<ValueType> *result) -> bool {
  auto header = bpm_->ReadPage(header_page_id_);
  auto root = header.As<BPlusTreeHeaderPage>()->root_page_id_;
  if (root == INVALID_PAGE_ID) {
    return false;
  }
  auto guard = bpm_->ReadPage(root);
  header.Drop();
  while (true) {
    if (guard.template As<BPlusTreePage>()->IsLeafPage()) {
      auto *leaf = guard.template As<LeafPage>();
      int position = LeafLowerBound(leaf, key, comparator_);
      if (position < leaf->GetSize() && comparator_(leaf->KeyAt(position), key) == 0 && !leaf->IsTombstone(position)) {
        result->push_back(leaf->ValueAt(position));
        return true;
      }
      return false;
    }
    auto *parent = guard.template As<InternalPage>();
    auto child = bpm_->ReadPage(parent->ValueAt(ChildIndex(parent, key, comparator_)));
    guard = std::move(child);
  }
}

/*****************************************************************************
 * INSERTION
 *****************************************************************************/
/**
 * @brief Insert constant key & value pair into b+ tree
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::Insert(const KeyType &key, const ValueType &value) -> bool {
  {
    auto optimistic = OptimisticLeaf<InternalPage>(bpm_, header_page_id_, key, comparator_);
    if (optimistic.has_value()) {
      auto *leaf = optimistic->template AsMut<LeafPage>();
      int position = LeafLowerBound(leaf, key, comparator_);
      if (position < leaf->GetSize() && comparator_(leaf->KeyAt(position), key) == 0) {
        if (!leaf->IsTombstone(position)) {
          return false;
        }
        leaf->ClearTombstone(position);
        leaf->SetValueAt(position, value);
        return true;
      }
      if (leaf->GetSize() < leaf->GetMaxSize()) {
        leaf->InsertAt(position, key, value);
        return true;
      }
    }
  }
  Context ctx;
  ctx.header_page_ = bpm_->WritePage(header_page_id_);
  auto root = ctx.header_page_->template As<BPlusTreeHeaderPage>()->root_page_id_;
  if (root == INVALID_PAGE_ID) {
    auto page_id = bpm_->NewPage();
    auto guard = bpm_->WritePage(page_id);
    auto *leaf = guard.template AsMut<LeafPage>();
    leaf->Init(leaf_max_size_);
    leaf->InsertAt(0, key, value);
    ctx.header_page_->template AsMut<BPlusTreeHeaderPage>()->root_page_id_ = page_id;
    return true;
  }
  auto current = bpm_->WritePage(root);
  while (true) {
    const auto *page = current.template As<BPlusTreePage>();
    if (page->GetSize() < page->GetMaxSize()) {
      ctx.write_set_.clear();
      ctx.header_page_.reset();
    }
    ctx.write_set_.push_back(std::move(current));
    if (page->IsLeafPage()) {
      break;
    }
    auto *parent = ctx.write_set_.back().template As<InternalPage>();
    auto next = parent->ValueAt(ChildIndex(parent, key, comparator_));
    current = bpm_->WritePage(next);
  }
  auto *leaf = ctx.write_set_.back().template AsMut<LeafPage>();
  int index = LeafLowerBound(leaf, key, comparator_);
  if (index < leaf->GetSize() && comparator_(leaf->KeyAt(index), key) == 0) {
    if (!leaf->IsTombstone(index)) {
      return false;
    }
    leaf->ClearTombstone(index);
    leaf->SetValueAt(index, value);
    return true;
  }
  if (leaf->GetSize() < leaf->GetMaxSize()) {
    leaf->InsertAt(index, key, value);
    return true;
  }
  page_id_t left_id = ctx.write_set_.back().GetPageId();
  page_id_t right_id = bpm_->NewPage();
  auto right_guard = bpm_->WritePage(right_id);
  auto *right = right_guard.template AsMut<LeafPage>();
  right->Init(leaf_max_size_);
  right->SetNextPageId(leaf->GetNextPageId());
  leaf->SetNextPageId(right_id);
  KeyType separator = leaf->SplitInsertTo(right, index, key, value);
  right_guard.Drop();
  ctx.write_set_.pop_back();
  while (!ctx.write_set_.empty()) {
    auto &guard = ctx.write_set_.back();
    auto *parent = guard.template AsMut<InternalPage>();
    int position = parent->ValueIndex(left_id) + 1;
    if (parent->GetSize() < parent->GetMaxSize()) {
      parent->InsertAt(position, separator, right_id);
      return true;
    }
    // Split through temporary entries, never writing beyond a physical page.
    std::vector<std::pair<KeyType, page_id_t>> entries;
    entries.reserve(parent->GetSize() + 1);
    for (int i = 0; i < parent->GetSize(); i++) {
      entries.emplace_back(parent->KeyAt(i), parent->ValueAt(i));
    }
    entries.insert(entries.begin() + position, {separator, right_id});
    size_t middle = entries.size() / 2;
    separator = entries[middle].first;
    left_id = guard.GetPageId();
    right_id = bpm_->NewPage();
    auto sibling_guard = bpm_->WritePage(right_id);
    auto *sibling = sibling_guard.template AsMut<InternalPage>();
    sibling->Init(internal_max_size_);
    parent->SetSize(0);
    for (size_t i = 0; i < entries.size(); i++) {
      auto *target = i < middle ? parent : sibling;
      target->InsertAt(target->GetSize(), entries[i].first, entries[i].second);
    }
    ctx.write_set_.pop_back();
  }
  BUSTUB_ENSURE(ctx.header_page_.has_value(), "root split needs header latch");
  auto root_id = bpm_->NewPage();
  auto root_guard = bpm_->WritePage(root_id);
  auto *new_root = root_guard.template AsMut<InternalPage>();
  new_root->Init(internal_max_size_);
  new_root->InsertAt(0, KeyType{}, left_id);
  new_root->InsertAt(1, separator, right_id);
  ctx.header_page_->template AsMut<BPlusTreeHeaderPage>()->root_page_id_ = root_id;
  return true;
}

/*****************************************************************************
 * REMOVE
 *****************************************************************************/
/**
 * @brief Delete key & value pair associated with input key
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::Remove(const KeyType &key) {
  {
    auto optimistic = OptimisticLeaf<InternalPage>(bpm_, header_page_id_, key, comparator_);
    if (!optimistic.has_value()) {
      return;
    }
    auto *leaf = optimistic->template AsMut<LeafPage>();
    int position = LeafLowerBound(leaf, key, comparator_);
    if (position >= leaf->GetSize() || comparator_(leaf->KeyAt(position), key) != 0 || leaf->IsTombstone(position)) {
      return;
    }
    if (leaf->GetSize() > leaf->GetMinSize() && leaf->GetSize() > 1) {
      leaf->AddTombstone(position);
      return;
    }
  }
  Context ctx;
  ctx.header_page_ = bpm_->WritePage(header_page_id_);
  auto *header = ctx.header_page_->template AsMut<BPlusTreeHeaderPage>();
  page_id_t root = header->root_page_id_;
  if (root == INVALID_PAGE_ID) {
    return;
  }

  auto current = bpm_->WritePage(root);
  while (true) {
    auto *page = current.template As<BPlusTreePage>();
    bool is_root = current.GetPageId() == root;
    bool safe = is_root ? page->GetSize() > (page->IsLeafPage() ? 1 : 2) : page->GetSize() > page->GetMinSize();
    if (safe) {
      ctx.write_set_.clear();
      ctx.header_page_.reset();
    }
    ctx.write_set_.push_back(std::move(current));
    if (page->IsLeafPage()) {
      break;
    }
    auto *parent = ctx.write_set_.back().template As<InternalPage>();
    current = bpm_->WritePage(parent->ValueAt(ChildIndex(parent, key, comparator_)));
  }

  auto *leaf = ctx.write_set_.back().template AsMut<LeafPage>();
  const int pos = LeafLowerBound(leaf, key, comparator_);
  if (pos >= leaf->GetSize() || comparator_(leaf->KeyAt(pos), key) != 0 || leaf->IsTombstone(pos)) {
    return;
  }

  leaf->AddTombstone(pos);

  // Pages that must be freed once all latches held by this operation are released.
  std::vector<page_id_t> pending_deletes;

  // Fix any underflow, from the leaf upwards.
  for (int level = static_cast<int>(ctx.write_set_.size()) - 1; level >= 1; level--) {
    auto *page = ctx.write_set_[level].template As<BPlusTreePage>();
    if (page->GetSize() >= page->GetMinSize()) {
      break;
    }
    auto *parent = ctx.write_set_[level - 1].template AsMut<InternalPage>();
    const int index = parent->ValueIndex(ctx.write_set_[level].GetPageId());
    const page_id_t left_pid = index > 0 ? parent->ValueAt(index - 1) : INVALID_PAGE_ID;
    const page_id_t right_pid = index + 1 < parent->GetSize() ? parent->ValueAt(index + 1) : INVALID_PAGE_ID;

    bool fixed = false;

    if (page->IsLeafPage()) {
      std::optional<WritePageGuard> left_guard;
      if (left_pid != INVALID_PAGE_ID) {
        // Sibling latches always go left to right, matching iterator latch coupling.
        // The parent write latch keeps the child identity stable during reacquisition.
        auto current_id = ctx.write_set_[level].GetPageId();
        ctx.write_set_[level].Drop();
        left_guard.emplace(bpm_->WritePage(left_pid));
        ctx.write_set_[level] = bpm_->WritePage(current_id);
      }
      auto *leaf = ctx.write_set_[level].template AsMut<LeafPage>();
      if (leaf->GetSize() >= leaf->GetMinSize()) {
        break;
      }
      if (left_guard.has_value()) {
        auto *left = left_guard->template AsMut<LeafPage>();
        while (leaf->GetSize() < leaf->GetMinSize() && left->GetSize() > left->GetMinSize()) {
          left->MoveOneTo(leaf, left->GetSize() - 1, 0);
        }
        parent->SetKeyAt(index, leaf->KeyAt(0));
        fixed = leaf->GetSize() >= leaf->GetMinSize();
      }
      if (!fixed && right_pid != INVALID_PAGE_ID) {
        auto right_guard = bpm_->WritePage(right_pid);
        auto *right = right_guard.template AsMut<LeafPage>();
        while (leaf->GetSize() < leaf->GetMinSize() && right->GetSize() > right->GetMinSize()) {
          right->MoveOneTo(leaf, 0, leaf->GetSize());
        }
        parent->SetKeyAt(index + 1, right->KeyAt(0));
        fixed = leaf->GetSize() >= leaf->GetMinSize();
      }
      if (!fixed && right_pid != INVALID_PAGE_ID) {
        // Merge the right sibling into the current leaf.
        const page_id_t victim = right_pid;
        {
          auto right_guard = bpm_->WritePage(victim);
          auto *right = right_guard.template AsMut<LeafPage>();
          right->MoveEntriesTo(leaf, 0);
          leaf->SetNextPageId(right->GetNextPageId());
        }
        parent->RemoveAt(index + 1);
        pending_deletes.push_back(victim);
        fixed = true;
      }
      if (!fixed && left_pid != INVALID_PAGE_ID) {
        // Merge the current leaf into the left sibling.
        const page_id_t victim = ctx.write_set_[level].GetPageId();
        const page_id_t next_of_victim = leaf->GetNextPageId();
        {
          auto *left = left_guard->template AsMut<LeafPage>();
          leaf->MoveEntriesTo(left, 0);
          left->SetNextPageId(next_of_victim);
        }
        parent->RemoveAt(index);
        pending_deletes.push_back(victim);
        fixed = true;
      }
    } else {
      auto *internal = ctx.write_set_[level].template AsMut<InternalPage>();
      if (left_pid != INVALID_PAGE_ID) {
        auto left_guard = bpm_->WritePage(left_pid);
        auto *left = left_guard.template AsMut<InternalPage>();
        if (left->GetSize() > left->GetMinSize()) {
          const int last = left->GetSize() - 1;
          const KeyType separator = parent->KeyAt(index);
          internal->InsertAt(0, separator, left->ValueAt(last));
          internal->SetKeyAt(1, separator);
          parent->SetKeyAt(index, left->KeyAt(last));
          left->RemoveAt(last);
          fixed = true;
        }
      }
      if (!fixed && right_pid != INVALID_PAGE_ID) {
        auto right_guard = bpm_->WritePage(right_pid);
        auto *right = right_guard.template AsMut<InternalPage>();
        if (right->GetSize() > right->GetMinSize()) {
          const KeyType separator = parent->KeyAt(index + 1);
          internal->InsertAt(internal->GetSize(), separator, right->ValueAt(0));
          parent->SetKeyAt(index + 1, right->KeyAt(1));
          right->RemoveAt(0);
          fixed = true;
        }
      }
      if (!fixed && right_pid != INVALID_PAGE_ID) {
        const page_id_t victim = right_pid;
        {
          auto right_guard = bpm_->WritePage(victim);
          auto *right = right_guard.template AsMut<InternalPage>();
          internal->InsertAt(internal->GetSize(), parent->KeyAt(index + 1), right->ValueAt(0));
          for (int i = 1; i < right->GetSize(); i++) {
            internal->InsertAt(internal->GetSize(), right->KeyAt(i), right->ValueAt(i));
          }
        }
        parent->RemoveAt(index + 1);
        pending_deletes.push_back(victim);
        fixed = true;
      }
      if (!fixed && left_pid != INVALID_PAGE_ID) {
        const page_id_t victim = ctx.write_set_[level].GetPageId();
        {
          auto left_guard = bpm_->WritePage(left_pid);
          auto *left = left_guard.template AsMut<InternalPage>();
          for (int i = 0; i < internal->GetSize(); i++) {
            const KeyType key = i == 0 ? parent->KeyAt(index) : internal->KeyAt(i);
            left->InsertAt(left->GetSize(), key, internal->ValueAt(i));
          }
        }
        parent->RemoveAt(index);
        ctx.write_set_[level].Drop();
        bpm_->DeletePage(victim);
        fixed = true;
      }
    }

    if (!fixed) {
      break;
    }
  }

  // Release every latch held on the descent path, then reconcile the new root.
  ctx.write_set_.clear();

  if (ctx.header_page_.has_value()) {
    page_id_t new_root = header->root_page_id_;
    while (new_root != INVALID_PAGE_ID) {
      WritePageGuard root_guard = bpm_->WritePage(new_root);
      auto *page = root_guard.template As<BPlusTreePage>();
      if (page->IsLeafPage()) {
        if (page->GetSize() == 0) {
          // An emptied root leaf means the tree has no keys at all.
          root_guard.Drop();
          pending_deletes.push_back(new_root);
          header->root_page_id_ = INVALID_PAGE_ID;
          new_root = INVALID_PAGE_ID;
        }
        break;
      }
      if (page->GetSize() > 1) {
        break;
      }
      // The root internal page has a single child: collapse it.
      const page_id_t child = root_guard.template As<InternalPage>()->ValueAt(0);
      root_guard.Drop();
      pending_deletes.push_back(new_root);
      header->root_page_id_ = child;
      new_root = child;
    }
  }

  for (const page_id_t victim : pending_deletes) {
    bpm_->DeletePage(victim);
  }
}

/*****************************************************************************
 * INDEX ITERATOR
 *****************************************************************************/
/**
 * @brief Input parameter is void, find the leftmost leaf page first, then construct
 * index iterator
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::Begin() -> INDEXITERATOR_TYPE {
  auto header = bpm_->ReadPage(header_page_id_);
  auto root = header.As<BPlusTreeHeaderPage>()->root_page_id_;
  if (root == INVALID_PAGE_ID) {
    return End();
  }
  auto guard = bpm_->ReadPage(root);
  header.Drop();
  while (!guard.template As<BPlusTreePage>()->IsLeafPage()) {
    auto child = bpm_->ReadPage(guard.template As<InternalPage>()->ValueAt(0));
    guard = std::move(child);
  }
  return INDEXITERATOR_TYPE(bpm_, std::move(guard), 0);
}

FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::Begin(const KeyType &key) -> INDEXITERATOR_TYPE {
  auto header = bpm_->ReadPage(header_page_id_);
  auto root = header.As<BPlusTreeHeaderPage>()->root_page_id_;
  if (root == INVALID_PAGE_ID) {
    return End();
  }
  auto guard = bpm_->ReadPage(root);
  header.Drop();
  while (!guard.template As<BPlusTreePage>()->IsLeafPage()) {
    auto *parent = guard.template As<InternalPage>();
    auto child = bpm_->ReadPage(parent->ValueAt(ChildIndex(parent, key, comparator_)));
    guard = std::move(child);
  }
  int index = LeafLowerBound(guard.template As<LeafPage>(), key, comparator_);
  return INDEXITERATOR_TYPE(bpm_, std::move(guard), index);
}

/**
 * @brief Input parameter is void, construct an index iterator representing the end
 * of the key/value pair in the leaf node
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::End() -> INDEXITERATOR_TYPE { return INDEXITERATOR_TYPE(); }

/**
 * @return Page id of the root of this tree
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::GetRootPageId() -> page_id_t {
  ReadPageGuard header_guard = bpm_->ReadPage(header_page_id_);
  return header_guard.As<BPlusTreeHeaderPage>()->root_page_id_;
}

template class BPlusTree<GenericKey<4>, RID, GenericComparator<4>>;

template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, 3>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, 2>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, 1>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, -1>;

template class BPlusTree<GenericKey<16>, RID, GenericComparator<16>>;

template class BPlusTree<GenericKey<32>, RID, GenericComparator<32>>;

template class BPlusTree<GenericKey<64>, RID, GenericComparator<64>>;

}  // namespace bustub
