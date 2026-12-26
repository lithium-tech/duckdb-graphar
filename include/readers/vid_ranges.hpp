#pragma once

#include "readers/adjacency_ranges.hpp"

#include <array>
#include <limits>
#include <span>

namespace duckdb::graphar_scan {

// Conservative, normalized half-open VID intervals; unknown predicates use Full().
class VidRanges {
public:
    static constexpr int64_t limit = std::numeric_limits<int64_t>::max();
    VidRanges() = default;
    VidRanges(const VidRanges&) = delete;
    VidRanges& operator=(const VidRanges&) = delete;
    VidRanges(VidRanges&&) = default;
    VidRanges& operator=(VidRanges&&) = default;
    explicit VidRanges(RowRanges&& input) : ranges(std::move(input)) {
        std::sort(ranges.begin(), ranges.end());
        size_t used = 0;
        for (auto range : ranges) {
            range.first = std::max<int64_t>(0, range.first);
            if (range.first >= range.second) continue;
            if (used && range.first <= ranges[used - 1].second) {
                ranges[used - 1].second = std::max(ranges[used - 1].second, range.second);
            } else {
                ranges[used++] = range;
            }
        }
        if (used == 1 && ranges.front() == full_range) {
            RowRanges empty(ranges.get_allocator());
            ranges.swap(empty);
            full = true;
        } else if (used != ranges.size()) {
            ranges.resize(used);
            // Avoid retaining capacity for discarded ranges.
            ranges.shrink_to_fit();
        }
    }
    static VidRanges Full(std::pmr::memory_resource* memory = std::pmr::get_default_resource()) {
        VidRanges result{RowRanges(memory)};
        result.full = true;
        return result;
    }
    VidRanges Copy(std::pmr::memory_resource* memory) const {
        VidRanges result{RowRanges(memory)};
        result.full = full;
        result.ranges.assign(ranges.begin(), ranges.end());
        return result;
    }
    std::optional<int64_t> Singleton() const {
        if (!full && ranges.size() == 1 && ranges.front().second - ranges.front().first == 1)
            return ranges.front().first;
        return std::nullopt;
    }
    bool IsFull() const { return full; }
    bool Empty() const { return !full && ranges.empty(); }
    std::span<const RowRange> Ranges() const {
        return full ? std::span<const RowRange>(&full_range, 1) : std::span<const RowRange>(ranges);
    }
    bool Intersects(int64_t begin, int64_t end) const {
        if (begin >= end) return false;
        const auto intervals = Ranges();
        const auto it = std::upper_bound(intervals.begin(), intervals.end(), begin,
                                         [](int64_t vid, const RowRange& range) { return vid < range.second; });
        return it != intervals.end() && it->first < end;
    }
    uint64_t CountWithin(int64_t bound) const {
        uint64_t result = 0;
        for (const auto& r : Ranges()) {
            if (r.first >= bound) break;
            result += std::min(r.second, bound) - r.first;
        }
        return result;
    }
    // Number of vertices in touched physical partitions (not an edge count).
    uint64_t PartitionCoverage(int64_t bound, int64_t chunk_size) const {
        uint64_t result = 0;
        int64_t previous_end = 0;
        for (const auto& range : Ranges()) {
            const auto end = std::min(range.second, bound);
            if (range.first >= end) break;
            const auto first = std::max(previous_end, range.first / chunk_size * chunk_size);
            const auto last = (end - 1) / chunk_size;
            const auto partition_end = last == (bound - 1) / chunk_size ? bound : (last + 1) * chunk_size;
            if (first < partition_end) result += partition_end - first;
            previous_end = partition_end;
        }
        return result;
    }
    // A fixed-size sample of long candidate intervals, without walking a
    // fragmented VID set or enumerating keys. Validate all windows before
    // asking the native membership executor to evaluate them.
    std::optional<std::array<RowRange, 3>> SampleWindows(int64_t bound, int64_t size) const {
        const auto intervals = Ranges();
        if (intervals.empty()) return std::nullopt;
        const auto lo = intervals.front().first;
        const auto hi = std::min(intervals.back().second, bound);
        if (hi - lo < 3 * size) return std::nullopt;
        const int64_t positions[] = {lo, lo + (hi - lo - size) / 2, hi - size};
        std::array<RowRange, 3> windows;
        int64_t previous_end = -1;
        for (size_t i = 0; i < windows.size(); ++i) {
            const auto position = positions[i];
            const auto it = std::upper_bound(intervals.begin(), intervals.end(), position,
                                             [](int64_t vid, const RowRange& range) { return vid < range.second; });
            if (it == intervals.end()) return std::nullopt;
            const auto end = std::min(it->second, bound);
            if (end - it->first < size) return std::nullopt;
            const auto start = std::max(it->first, std::min(position, end - size));
            if (start < previous_end) return std::nullopt;
            previous_end = start + size;
            windows[i] = {start, previous_end};
        }
        return windows;
    }
    void Intersect(VidRanges&& other) {
        if (other.IsFull()) return;
        if (IsFull()) {
            ranges = std::move(other.ranges);
            full = false;
            return;
        }
        ranges = IntersectRanges(ranges, other.ranges);
    }

private:
    static constexpr RowRange full_range{0, limit};
    RowRanges ranges;
    bool full = false;
};

// Intersect a monotone chunk-local frontier producer with normalized global
// VID intervals without materializing another set of vertices or ranges.
class VidRangeIntersection {
public:
    template <class Pull, class Check>
    std::optional<RowRange> Next(Pull pull, int64_t base, const VidRanges& domain, Check check) {
        if (domain.IsFull()) return pull();
        if (done) return std::nullopt;
        const auto ranges = domain.Ranges();
        while (true) {
            if (pending) {
                // The producer checks interruption when supplying a range. A
                // retained range can yield many intersections without another pull.
                check();
            } else {
                pending = pull();
                if (!pending) break;
                const auto begin = base + pending->first;
                index = std::upper_bound(ranges.begin() + index, ranges.end(), begin,
                                         [](int64_t vid, const RowRange& range) { return vid < range.second; }) -
                        ranges.begin();
            }
            if (index == ranges.size()) break;
            const auto lo = std::max(base + pending->first, ranges[index].first);
            const auto hi = std::min(base + pending->second, ranges[index].second);
            const auto end = base + pending->second;
            if (end <= ranges[index].second) pending.reset();
            if (ranges[index].second <= end) ++index;
            if (lo < hi) return RowRange{lo - base, hi - base};
        }
        done = true;
        pending.reset();
        return std::nullopt;
    }

    bool Exhausted(bool producer_done) const { return done || (producer_done && !pending); }

private:
    std::optional<RowRange> pending;
    size_t index = 0;
    bool done = false;
};

enum class VidMembershipMatch { NONE, ALL, UNKNOWN };
// BLOOM checks only the remaining conjuncts when no vector probe will run.
enum class VidMembershipProof { PREFIX, BLOOM, ALL };

// Trim only halves for which the published filter proves absence.
template <class Reject, class Check>
RowRange NarrowVidRange(RowRange range, int64_t minimum, Reject reject, Check check) {
    while (range.second - range.first > minimum) {
        check();
        const auto middle = range.first + (range.second - range.first) / 2;
        if (reject(RowRange{range.first, middle}))
            range.first = middle;
        else if (reject(RowRange{middle, range.second}))
            range.second = middle;
        else
            break;
    }
    return range;
}

// Map one bounded, selectively probed block in increasing CSR order. The
// unrefined physical interval is obtained from the same endpoint reads, so
// rejecting a fragmented selection never requires a second CSR pass.
struct MembershipBlockResult {
    bool refined;
    bool includes_end;
};

template <class Map>
MembershipBlockResult MapMembershipBlock(RowRange block, std::span<const RowRange> candidates, RowRanges& rows,
                                         int64_t file_size, Map map) {
    if (candidates.empty()) return {true, false};
    const auto first =
        candidates.front().first == block.first
            ? std::optional<int64_t>{}
            : std::optional<int64_t>{block.first == 0 ? 0 : map({block.first, block.first}, candidates).first};
    int64_t begin = first.value_or(0), end = 0, kept = 0;
    // Account for file-skipping gaps separately: a large gap must not
    // subsidize unrelated fragmentation elsewhere in the block.
    int64_t file_gaps = 0;
    const auto skips_file = [file_size](int64_t lo, int64_t hi) {
        return hi / file_size > lo / file_size + (lo % file_size != 0);
    };
    for (size_t i = 0; i < candidates.size(); ++i) {
        const auto physical = map(candidates[i], candidates.subspan(i));
        if (!i && !first) begin = physical.first;
        end = physical.second;
        if (physical.first == physical.second) continue;
        const auto previous = rows.empty() ? begin : rows.back().second;
        // A complete physical edge file between surviving intervals can be
        // omitted without opening data metadata. Avoid rounding overflow.
        const bool whole_file = skips_file(previous, physical.first);
        if (whole_file) file_gaps += physical.first - previous;
        kept += physical.second - physical.first;
        // Retaining a one- or two-row gap avoids an extra two-coordinate
        // range descriptor. Do not fill a gap that omits an entire file.
        if (!rows.empty() && !whole_file && physical.first - previous <= 2) {
            kept += physical.first - previous;
            rows.back().second = physical.second;
        } else {
            rows.push_back(physical);
        }
    }
    if (candidates.back().second != block.second) end = map({block.second, block.second}, {}).first;
    if (rows.empty()) return {true, false};
    const auto last = rows.back().second;
    if (skips_file(last, end)) file_gaps += end - last;
    const auto removed = end - begin - kept;
    const auto other_gaps = removed - file_gaps;
    // Use separate work bounds for ordinary gaps and complete-file gaps.
    // The former must justify their own fragmentation even when the latter
    // already pay for the initial probe. These are row-unit work heuristics,
    // not estimates of Parquet decoding cost or elapsed time.
    const auto overhead =
        static_cast<uint64_t>(block.second - block.first) + 2 * static_cast<uint64_t>(candidates.size()) + 2;
    if (other_gaps >= kept && static_cast<uint64_t>(other_gaps) >= overhead) return {true, last == end};
    if (file_gaps && static_cast<uint64_t>(file_gaps) >= overhead) {
        // Keep only gaps that skip a complete file. All physical coordinates
        // have already been mapped, so compaction needs no offset replay.
        if (!skips_file(begin, rows.front().first)) rows.front().first = begin;
        size_t used = 1;
        for (size_t i = 1; i < rows.size(); ++i) {
            if (skips_file(rows[used - 1].second, rows[i].first))
                rows[used++] = rows[i];
            else
                rows[used - 1].second = rows[i].second;
        }
        rows.resize(used);
        if (!skips_file(last, end)) rows.back().second = end;
        return {true, rows.back().second == end};
    }
    rows.clear();
    if (begin < end) rows.emplace_back(begin, end);
    return {false, true};
}

// A suspended partition retains at most one fine block plus bounded coarse
// lookahead. Fine blocks are mapped once, after preceding coarse ranges, so
// the existing monotone CSR reader never has to replay speculative offsets.
class VidMembershipRanges {
public:
    explicit VidMembershipRanges(std::pmr::memory_resource* memory) : candidates(memory), buffered(memory) {}

    template <class Pull, class Classify, class Narrow, class Probe, class Admit, class Check, class Map,
              class Lookahead>
    std::optional<RowRange> Next(Pull pull, Classify classify, Narrow narrow, Probe probe, Admit admit, Check check,
                                 int64_t batch_size, int64_t file_size, Map map, Lookahead lookahead) {
        auto map_coarse = [&](RowRange range, std::span<const RowRange> upcoming) {
            last_vid_end = range.second;
            return map(range, upcoming);
        };
        auto pop_buffer = [&]() -> RowRange {
            const auto range = buffered[index++];
            if (!mapped) return map_coarse(range, std::span<const RowRange>(buffered).subspan(index - 1));
            last_vid_end = index == buffered.size() ? mapped_vid_end : 0;
            return range;
        };
        if (index < buffered.size()) return pop_buffer();
        buffered.clear();
        index = 0;
        while (true) {
            const auto plan = NextPlan(pull, classify, narrow, probe, admit, check, batch_size);
            if (!plan) return std::nullopt;
            if (plan->fine) {
                check();
                const auto block = *pending_block;
                const auto result = MapMembershipBlock(block, candidates, buffered, file_size, map);
                pending_block.reset();
                candidates.clear();
                if (result.refined) {
                    stride = batch_size;
                } else {
                    // A physically weak block also triggers backoff. Its
                    // coarse interval is already mapped, so retain that work.
                    skip = stride;
                    GrowStride(batch_size);
                }
                if (buffered.empty()) continue;
                mapped = true;
                mapped_vid_end = result.includes_end ? block.second : 0;
                return pop_buffer();
            }
            // Preserve the existing selective CSR lookahead for short or
            // otherwise coarse intervals. Never pull past an unmapped fine
            // block (its candidates are retained until the next call).
            const std::span<const RowRange> current(&plan->range, 1);
            if (!lookahead(plan->range)) return map_coarse(plan->range, current);
            const auto following = NextPlan(pull, classify, narrow, probe, admit, check, batch_size);
            if (!following || following->fine) return map_coarse(plan->range, current);
            mapped = false;
            buffered.push_back(plan->range);
            buffered.push_back(following->range);
            while (buffered.size() < static_cast<size_t>(batch_size)) {
                const auto next = NextPlan(pull, classify, narrow, probe, admit, check, batch_size);
                if (!next || next->fine) break;
                buffered.push_back(next->range);
            }
            return pop_buffer();
        }
    }

    bool Exhausted(bool producer_done) const {
        return producer_done && remaining.first == remaining.second && !pending_block && index == buffered.size();
    }
    bool EndsAt(int64_t width) const { return last_vid_end == width; }

private:
    struct Plan {
        RowRange range;
        bool fine;
    };

    // Exponential probe spacing bounds work on dense stretches, but never
    // treats a weak local sample as proof about the rest of the partition.
    // Resume probing at later positions; every coarse span remains eligible
    // for the cheaper statistics proof and prefix narrowing.
    void GrowStride(int64_t batch_size) {
        const auto length = remaining.second - remaining.first;
        stride = std::max(batch_size, stride + std::min(stride, std::max<int64_t>(0, length - stride)));
    }

    template <class Pull, class Classify, class Narrow, class Probe, class Admit, class Check>
    std::optional<Plan> NextPlan(Pull pull, Classify classify, Narrow narrow, Probe probe, Admit admit, Check check,
                                 int64_t batch_size) {
        if (pending_block) return Plan{*pending_block, true};
        auto trim = [&](RowRange range) -> std::optional<RowRange> {
            const auto match = classify(range, VidMembershipProof::PREFIX);
            if (match == VidMembershipMatch::NONE) return std::nullopt;
            return match == VidMembershipMatch::ALL ? range : narrow(range);
        };
        while (true) {
            bool initial = false, checked_original = false;
            if (remaining.first == remaining.second) {
                const auto range = pull();
                if (!range) return std::nullopt;
                const bool checked_bloom = range->second - range->first < batch_size;
                const auto match =
                    classify(*range, checked_bloom ? VidMembershipProof::ALL : VidMembershipProof::PREFIX);
                if (match == VidMembershipMatch::NONE) continue;
                if (match == VidMembershipMatch::ALL) return Plan{*range, false};
                const auto narrowed = narrow(*range);
                // Coarse prefix proofs are independent of fine admission.
                const auto width = narrowed.second - narrowed.first;
                if (width < batch_size || !admit(narrowed)) {
                    // No vector probe follows. A bounded Bloom rejection can
                    // still avoid CSR mapping and the entire physical task.
                    // Check only the missing conjuncts, never recheck prefix
                    // statistics or enumerate a large range for this fallback.
                    if (!checked_bloom && width <= batch_size &&
                        classify(narrowed, VidMembershipProof::BLOOM) == VidMembershipMatch::NONE)
                        continue;
                    return Plan{narrowed, false};
                }
                remaining = narrowed;
                stride = batch_size;
                skip = 0;
                initial = true;
                checked_original = narrowed == *range;
            }
            const auto begin = remaining.first;
            // Even after a weak physical block, leave a later probe if
            // there is more work. Never skip the remainder wholesale.
            auto position = begin + std::min(skip, std::max<int64_t>(0, remaining.second - begin - batch_size));
            skip = 0;
            while (position < remaining.second) {
                check();
                const RowRange block{position, position + std::min(batch_size, remaining.second - position)};
                candidates.clear();
                if (probe(block, candidates, checked_original && block == remaining)) {
                    pending_block = block;
                    remaining.first = block.second;
                    if (begin < block.first) {
                        if (auto prefix = trim({begin, block.first})) return Plan{*prefix, false};
                    }
                    return Plan{block, true};
                }
                position += std::min(stride, remaining.second - position);
                // Sample the final window too, without overlapping a
                // previously probed block. Dense prefixes are not evidence
                // about sparse tails.
                if (position == remaining.second && block.second < remaining.second)
                    position = std::max(block.second, remaining.second - batch_size);
                GrowStride(batch_size);
            }
            // If all probes were weak, coalesce the untouched part rather
            // than map one CSR interval per probe. This preserves a complete
            // partition's count-only fast path on dense membership.
            const auto range = remaining;
            remaining = {0, 0};
            if (initial) return Plan{range, false};
            if (auto coarse = trim(range)) return Plan{*coarse, false};
        }
    }

    RowRange remaining{0, 0};
    std::optional<RowRange> pending_block;
    RowRanges candidates;
    RowRanges buffered;
    size_t index = 0;
    int64_t stride = 0;
    int64_t skip = 0;
    int64_t last_vid_end = 0;
    int64_t mapped_vid_end = 0;
    bool mapped = false;
};

// Reserve partition descriptors in physical order without copying the underlying VID intervals.
// Only Reserve mutates the global cursor; NextRange advances a reserved descriptor independently.
class VidPartitions {
public:
    struct Selection {
        int64_t chunk;
        size_t first;
        size_t last;
    };

    VidPartitions(VidRanges domain, int64_t vertex_count, int64_t chunk_size)
        : domain(std::move(domain)), vertex_count(vertex_count), chunk_size(chunk_size) {
        int64_t previous = -1;
        for (const auto& range : this->domain.Ranges()) {
            const auto end = std::min(range.second, vertex_count);
            if (range.first >= end) break;
            rows += end - range.first;
            const auto first = std::max(previous + 1, range.first / chunk_size);
            const auto last = (end - 1) / chunk_size;
            if (first <= last) count += last - first + 1;
            previous = last;
        }
    }

    int64_t Count() const { return count; }
    int64_t RowCount() const { return rows; }
    std::span<const RowRange> Ranges() const { return domain.Ranges(); }

    Selection Reserve() {
        const auto ranges = domain.Ranges();
        const auto chunk = std::max(position, ranges[next_range].first) / chunk_size;
        const auto first = next_range;
        const auto end = Base(chunk) + Width(chunk);
        if (ranges[next_range].second <= end) {
            ++next_range;
            // Skip a long run of intervals inside one partition without holding the queue lock for a linear scan.
            if (next_range < ranges.size() && ranges[next_range].second <= end) {
                next_range = std::upper_bound(ranges.begin() + next_range, ranges.end(), end,
                                              [](int64_t row, const RowRange& range) { return row < range.second; }) -
                             ranges.begin();
            }
        }
        const auto last = next_range + (next_range < ranges.size() && ranges[next_range].first < end);
        position = end;
        return {chunk, first, last};
    }

    int64_t Base(int64_t chunk) const { return chunk * chunk_size; }
    int64_t Width(int64_t chunk) const { return std::min(vertex_count - Base(chunk), chunk_size); }

    bool NextRange(Selection& selected, RowRange& range) const {
        if (selected.first == selected.last) return false;
        const auto base = Base(selected.chunk);
        const auto end = base + Width(selected.chunk);
        const auto& input = domain.Ranges()[selected.first++];
        range = {std::max(base, input.first) - base, std::min(end, input.second) - base};
        return true;
    }

private:
    const VidRanges domain;
    const int64_t vertex_count;
    const int64_t chunk_size;
    int64_t count = 0;
    int64_t rows = 0;
    int64_t position = 0;
    size_t next_range = 0;
};

}  // namespace duckdb::graphar_scan
