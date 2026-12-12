#include <array>
#include <charconv>
#include <cstdint>
#include <iostream>
#include <limits>
#include <string>
#include <string_view>

namespace {

template <typename Integer>
bool parseInteger(std::string_view text, Integer& number) {
    if (text.empty()) {
        return false;
    }
    const auto end = text.data() + text.size();
    const auto result = std::from_chars(text.data(), end, number);
    return result.ec == std::errc{} && result.ptr == end;
}

template <std::size_t Size>
bool split(std::string_view line, char separator, std::array<std::string_view, Size>& fields) {
    for (std::size_t index = 0; index + 1 < Size; ++index) {
        const auto end = line.find(separator);
        if (end == std::string_view::npos) {
            return false;
        }
        fields[index] = line.substr(0, end);
        line.remove_prefix(end + 1);
    }
    fields.back() = line;
    return line.find(separator) == std::string_view::npos;
}

bool parseCents(std::string_view amount, std::int64_t& cents) {
    const bool negative = !amount.empty() && amount.front() == '-';
    if (negative) {
        amount.remove_prefix(1);
    }
    const auto point = amount.find('.');
    if (point == std::string_view::npos || amount.size() - point != 3) {
        return false;
    }
    std::uint64_t whole{};
    std::uint64_t fraction{};
    if (!parseInteger(amount.substr(0, point), whole)
        || !parseInteger(amount.substr(point + 1), fraction)
        || whole > (std::numeric_limits<std::int64_t>::max() - fraction) / 100) {
        return false;
    }
    cents = static_cast<std::int64_t>(whole * 100 + fraction);
    if (negative) {
        cents = -cents;
    }
    return true;
}

int mapEvents() {
    for (std::string line; std::getline(std::cin, line);) {
        std::array<std::string_view, 5> fields{};
        std::uint64_t eventId{}, userId{}, timestamp{};
        std::int64_t cents{};
        if (!split(line, ',', fields)
            || !parseInteger(fields[0], eventId) || eventId == 0
            || !parseInteger(fields[1], userId) || userId == 0
            || fields[2].empty() || fields[2].find('\t') != std::string_view::npos
            || !parseInteger(fields[3], timestamp)
            || !parseCents(fields[4], cents)) {
            std::cerr << "reporter:counter:Events,MalformedRows,1\n";
            continue;
        }
        std::cout << fields[2] << "\t1\t" << cents << '\n';
    }
    return std::cin.eof() && std::cout.flush() ? 0 : 1;
}

int aggregateEvents() {
    std::string currentType;
    std::uint64_t count{};
    std::int64_t cents{};
    for (std::string line; std::getline(std::cin, line);) {
        std::array<std::string_view, 3> fields{};
        std::uint64_t partialCount{};
        std::int64_t partialCents{};
        if (!split(line, '\t', fields) || fields[0].empty()
            || !parseInteger(fields[1], partialCount) || !parseInteger(fields[2], partialCents)) {
            std::cerr << "Invalid intermediate record: " << line << '\n';
            return 1;
        }
        if (fields[0] != currentType) {
            if (!currentType.empty()) {
                std::cout << currentType << '\t' << count << '\t' << cents << '\n';
            }
            currentType = fields[0];
            count = 0;
            cents = 0;
        }
        if (__builtin_add_overflow(count, partialCount, &count)
            || __builtin_add_overflow(cents, partialCents, &cents)) {
            std::cerr << "Aggregate overflow for " << currentType << '\n';
            return 1;
        }
    }
    if (!currentType.empty()) {
        std::cout << currentType << '\t' << count << '\t' << cents << '\n';
    }
    return std::cin.eof() && std::cout.flush() ? 0 : 1;
}

}  // namespace

int main(int argc, char* argv[]) {
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);

    if (argc == 2 && std::string_view{argv[1]} == "map") {
        return mapEvents();
    }
    if (argc == 2 && std::string_view{argv[1]} == "aggregate") {
        return aggregateEvents();
    }
    std::cerr << "Usage: aggregate map|aggregate\n";
    return 2;
}
