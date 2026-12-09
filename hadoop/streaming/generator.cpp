#include <array>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <string>
#include <string_view>

int main() {
    std::ios::sync_with_stdio(false);

    constexpr std::uint64_t kTargetBytes = 200ULL * 1024 * 1024;
    constexpr std::uint64_t kBadRows = 100;
    constexpr std::uint32_t kSeed = 42;
    constexpr std::array<std::string_view, 5> kTypes = {
        "view", "click", "add_to_cart", "purchase", "refund"};

    std::mt19937 random(kSeed);
    std::uint64_t bytes = 0;
    std::uint64_t valid_rows = 0;
    std::uint64_t bad_rows = 0;
    std::uint64_t event_id = 0;
    std::ostringstream row;
    row << std::setfill('0');

    while (bytes < kTargetBytes || bad_rows < kBadRows) {
        const auto type = kTypes[random() % kTypes.size()];
        const auto user_id = 1 + random() % 100'000;
        const auto produced_at = 1'796'100'000 + random() % 86'400;
        const auto random_cents = 1 + random() % 100'000;
        const auto cents = (type == "view" || type == "click") ? 0 : random_cents;

        row.str("");
        row << ++event_id << ',' << user_id << ',' << type << ',' << produced_at << ',';
        if (bad_rows < kBadRows && bytes >= kTargetBytes * (bad_rows + 1) / kBadRows) {
            row << "invalid";
            ++bad_rows;
        } else {
            if (type == "refund") {
                row << '-';
            }
            row << cents / 100 << '.' << std::setw(2) << cents % 100;
            ++valid_rows;
        }
        row << '\n';

        const auto line = row.view();
        std::cout << line;
        bytes += line.size();
    }

    std::cout.flush();
    if (!std::cout) {
        return 1;
    }
    std::cerr << "seed=" << kSeed << " valid_rows=" << valid_rows << " bad_rows=" << bad_rows
              << " bytes=" << bytes << '\n';
}
