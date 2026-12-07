#include <array>
#include <charconv>
#include <cstdint>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>

namespace {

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

std::optional<std::int64_t> ParseAmount(std::string_view amount) {
    const auto dot = amount.find('.');
    const auto whole = amount.substr(0, dot);
    if (!ParseInteger<std::int64_t>(whole)) {
        return std::nullopt;
    }

    const auto fraction = dot == std::string_view::npos ? std::string_view{} : amount.substr(dot + 1);
    if (dot != std::string_view::npos &&
        (fraction.size() > 2 || !ParseInteger<unsigned>(fraction))) {
        return std::nullopt;
    }

    std::string cents(whole);
    cents.append(fraction);
    cents.append(2 - fraction.size(), '0');
    return ParseInteger<std::int64_t>(cents);
}

bool MapEvent(std::string_view line) {
    if (line.ends_with('\r')) {
        line.remove_suffix(1);
    }

    std::array<std::string_view, 4> fields;
    for (auto& field : fields) {
        const auto comma = line.find(',');
        if (comma == std::string_view::npos) {
            return false;
        }
        field = line.substr(0, comma);
        line.remove_prefix(comma + 1);
    }

    const auto& [event_id, user_id, type, produced_at] = fields;
    constexpr std::string_view allowed_type_chars =
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-";
    const auto cents = ParseAmount(line);
    if (!ParseInteger<std::uint64_t>(event_id) || !ParseInteger<std::uint64_t>(user_id) ||
        !ParseInteger<std::uint64_t>(produced_at) || type.empty() ||
        type.find_first_not_of(allowed_type_chars) != std::string_view::npos || !cents) {
        return false;
    }

    std::cout << type << "\t1\t" << *cents << '\n';
    return true;
}

}  // namespace

int main() {
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);

    std::string line;
    while (std::getline(std::cin, line)) {
        if (!MapEvent(line)) {
            std::cerr << "reporter:counter:Events,BadRows,1\n";
        }
    }
    std::cout.flush();
    return std::cin.bad() || !std::cout ? 1 : 0;
}
