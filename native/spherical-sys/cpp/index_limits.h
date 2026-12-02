// Count admission for the private S2Builder adaptation. Counts and exclusive
// traversal endpoints must fit the index type too. Check actual storage
// growth, including bulk crossings, rather than source-edge estimates.
#ifndef GOMETRY_SPHERICAL_INDEX_LIMITS_H
#define GOMETRY_SPHERICAL_INDEX_LIMITS_H

#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <type_traits>

namespace gometry_spherical_detail {

template <class Index>
constexpr bool indexed_growth_fits(std::size_t count, std::size_t extra) {
  static_assert(std::is_integral_v<Index>);
  constexpr auto limit =
      static_cast<std::size_t>(std::numeric_limits<Index>::max());
  return extra <= limit && count <= limit - extra;
}

// Called before both narrowing the new ID and mutating the indexed storage.
// The bridge's existing exception boundary returns this as a native error.
template <class Index>
void require_indexed_growth(std::size_t count, std::size_t extra) {
  if (!indexed_growth_fits<Index>(count, extra)) {
    throw std::length_error("spherical builder indexed storage width exceeded");
  }
}

static_assert(indexed_growth_fits<std::int32_t>(2147483646, 1));
static_assert(indexed_growth_fits<std::int32_t>(2147483647, 0));
static_assert(!indexed_growth_fits<std::int32_t>(2147483647, 1));
static_assert(!indexed_growth_fits<std::int32_t>(0, 2147483648ULL));
static_assert(!indexed_growth_fits<std::int32_t>(
    std::numeric_limits<std::size_t>::max(), 1));
static_assert(indexed_growth_fits<std::uint32_t>(4294967294ULL, 1));
static_assert(indexed_growth_fits<std::uint32_t>(4294967295ULL, 0));
static_assert(!indexed_growth_fits<std::uint32_t>(4294967295ULL, 1));

} // namespace gometry_spherical_detail
#endif
