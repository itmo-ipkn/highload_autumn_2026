#include <cstdint>
#include <iostream>
#include <limits>
#include <string>
#include <string_view>

#include "parse_integer.hpp"

int main() {
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);

    std::string line;
    std::string type;
    std::uint64_t count = 0;
    std::int64_t cents = 0;
    while (std::getline(std::cin, line)) {
        const std::string_view record(line);
        const auto first_tab = record.find('\t');
        if (first_tab == std::string_view::npos || first_tab == 0) {
            std::cerr << "Expected a type followed by tab-separated count and amount\n";
            return 1;
        }
        const auto second_tab = record.find('\t', first_tab + 1);
        if (second_tab == std::string_view::npos) {
            std::cerr << "Expected a count followed by a tab and amount\n";
            return 1;
        }

        const auto next_type = record.substr(0, first_tab);
        const auto next_count = ParseInteger<std::uint64_t>(record.substr(first_tab + 1, second_tab - first_tab - 1));
        const auto next_cents = ParseInteger<std::int64_t>(record.substr(second_tab + 1));
        if (!next_count || *next_count == 0 || !next_cents || next_type < type) {
            std::cerr << "Invalid aggregate record or unsorted type\n";
            return 1;
        }
        if (next_type != type) {
            if (!type.empty()) {
                std::cout << type << '\t' << count << '\t' << cents << '\n';
            }
            type = next_type;
            count = 0;
            cents = 0;
        }
        if (*next_count > std::numeric_limits<std::uint64_t>::max() - count ||
            (*next_cents > 0 && cents > std::numeric_limits<std::int64_t>::max() - *next_cents) ||
            (*next_cents < 0 && cents < std::numeric_limits<std::int64_t>::min() - *next_cents)) {
            std::cerr << "Aggregate overflow for type " << type << '\n';
            return 1;
        }
        count += *next_count;
        cents += *next_cents;
    }

    if (!type.empty()) {
        std::cout << type << '\t' << count << '\t' << cents << '\n';
    }
    std::cout.flush();
    return std::cin.bad() || !std::cout ? 1 : 0;
}
