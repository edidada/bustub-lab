#include "buffer/arc_replacer.h"

#include <algorithm>
#include <stdexcept>

namespace bustub {
ArcReplacer::ArcReplacer(size_t num_frames) : replacer_size_(num_frames) {}

auto ArcReplacer::Evict() -> std::optional<frame_id_t> {
  std::lock_guard lock(latch_);
  auto take = [&](std::list<frame_id_t> &live, std::list<page_id_t> &ghost,
                  ArcStatus status) -> std::optional<frame_id_t> {
    for (auto it = live.rbegin(); it != live.rend(); ++it) {
      auto entry = alive_map_.at(*it);
      if (!entry->evictable_) {
        continue;
      }
      auto frame = entry->frame_id_;
      auto page = entry->page_id_;
      live.erase(std::prev(it.base()));
      alive_map_.erase(frame);
      alive_positions_.erase(frame);
      entry->arc_status_ = status;
      entry->evictable_ = false;
      ghost.push_front(page);
      ghost_map_[page] = entry;
      ghost_positions_[page] = ghost.begin();
      curr_size_--;
      return frame;
    }
    return std::nullopt;
  };
  if (mru_.size() >= mru_target_size_) {
    auto victim = take(mru_, mru_ghost_, ArcStatus::MRU_GHOST);
    return victim ? victim : take(mfu_, mfu_ghost_, ArcStatus::MFU_GHOST);
  }
  auto victim = take(mfu_, mfu_ghost_, ArcStatus::MFU_GHOST);
  return victim ? victim : take(mru_, mru_ghost_, ArcStatus::MRU_GHOST);
}

void ArcReplacer::RecordAccess(frame_id_t frame_id, page_id_t page_id, [[maybe_unused]] AccessType access_type) {
  std::lock_guard lock(latch_);
  if (frame_id < 0 || static_cast<size_t>(frame_id) >= replacer_size_) {
    throw std::out_of_range("invalid ARC frame");
  }
  auto found = alive_map_.find(frame_id);
  if (found != alive_map_.end()) {
    auto entry = found->second;
    auto &old = entry->arc_status_ == ArcStatus::MRU ? mru_ : mfu_;
    mfu_.splice(mfu_.begin(), old, alive_positions_.at(frame_id));
    alive_positions_[frame_id] = mfu_.begin();
    entry->arc_status_ = ArcStatus::MFU;
    return;
  }
  auto ghost = ghost_map_.find(page_id);
  ArcStatus destination = ArcStatus::MRU;
  if (ghost != ghost_map_.end()) {
    bool recent = ghost->second->arc_status_ == ArcStatus::MRU_GHOST;
    auto &old = recent ? mru_ghost_ : mfu_ghost_;
    auto &other = recent ? mfu_ghost_ : mru_ghost_;
    size_t delta = std::max<size_t>(1, other.size() / old.size());
    if (recent) {
      mru_target_size_ = std::min(replacer_size_, mru_target_size_ + delta);
    } else {
      mru_target_size_ -= std::min(mru_target_size_, delta);
    }
    old.erase(ghost_positions_.at(page_id));
    ghost_positions_.erase(page_id);
    ghost_map_.erase(ghost);
    destination = ArcStatus::MFU;
  } else {
    auto forget = [&](std::list<page_id_t> &list) {
      if (!list.empty()) {
        auto page = list.back();
        list.pop_back();
        ghost_map_.erase(page);
        ghost_positions_.erase(page);
      }
    };
    if (mru_.size() + mru_ghost_.size() == replacer_size_) {
      forget(mru_ghost_);
    } else if (mru_.size() + mfu_.size() + ghost_map_.size() == 2 * replacer_size_) {
      forget(mfu_ghost_);
    }
  }
  auto entry = std::make_shared<FrameStatus>(page_id, frame_id, false, destination);
  auto &list = destination == ArcStatus::MRU ? mru_ : mfu_;
  list.push_front(frame_id);
  alive_map_[frame_id] = entry;
  alive_positions_[frame_id] = list.begin();
}

void ArcReplacer::SetEvictable(frame_id_t frame_id, bool set_evictable) {
  std::lock_guard lock(latch_);
  if (frame_id < 0 || static_cast<size_t>(frame_id) >= replacer_size_) {
    throw std::out_of_range("invalid ARC frame");
  }
  auto found = alive_map_.find(frame_id);
  if (found == alive_map_.end() || found->second->evictable_ == set_evictable) {
    return;
  }
  found->second->evictable_ = set_evictable;
  if (set_evictable) {
    curr_size_++;
  } else {
    curr_size_--;
  }
}

void ArcReplacer::Remove(frame_id_t frame_id) {
  std::lock_guard lock(latch_);
  auto found = alive_map_.find(frame_id);
  if (found == alive_map_.end()) {
    return;
  }
  auto entry = found->second;
  if (!entry->evictable_) {
    throw std::logic_error("cannot remove pinned ARC frame");
  }
  auto &list = entry->arc_status_ == ArcStatus::MRU ? mru_ : mfu_;
  list.erase(alive_positions_.at(frame_id));
  alive_positions_.erase(frame_id);
  alive_map_.erase(found);
  curr_size_--;
}

auto ArcReplacer::Size() -> size_t {
  std::lock_guard lock(latch_);
  return curr_size_;
}
}  // namespace bustub
