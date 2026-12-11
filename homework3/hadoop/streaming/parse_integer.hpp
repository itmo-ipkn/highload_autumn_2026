#pragma once

#include <charconv>
#include <optional>
#include <string_view>

template <typename Number>
std::optional<Number> ParseInteger(std::string_view text) {
    if (text.empty()) {
        return std::nullopt;
    }
    Number value{};
    const auto end = text.data() + text.size();
    const auto result = std::from_chars(text.data(), end, value);
    if (result.ec != std::errc{} || result.ptr != end) {
        return std::nullopt;
    }
    return value;
}
