/// Генератор CSV с событиями для HDFS
/// Запуск: gen_csv <файл> <строк> [seed]

#include <ctime>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <string>
#include <string_view>

namespace {

constexpr std::string_view kTypes[] = {"view", "click", "add_to_cart",
                                       "purchase", "refund"};

// Время в UTC в виде 2026-12-06T21:00:00Z
std::string iso_utc(std::time_t t_s) {
  std::tm tm{};
  gmtime_r(&t_s, &tm);
  std::ostringstream os;
  os << std::put_time(&tm, "%FT%TZ");
  return os.str();
}

} // namespace

int main(int argc, char *argv[]) {
  if (argc < 3) {
    std::cerr << "usage: gen_csv <file> <rows> [seed]\n";
    return 1;
  }

  const std::string path = argv[1];
  const long long rows = std::stoll(argv[2]);
  std::mt19937 rng(argc > 3 ? std::stoul(argv[3]) : 42u);

  std::ofstream out(path);
  if (!out) {
    std::cerr << "cannot open " << path << '\n';
    return 1;
  }
  out << std::fixed << std::setprecision(2);

  std::uniform_int_distribution<int> percent(0, 99);         // выбор типа
  std::uniform_int_distribution<long long> user(1, 100'000); // user_id
  std::uniform_int_distribution<long long> cents(0, 49'999); // сумма в копейках
  std::uniform_int_distribution<long long> age(0, 90LL * 24 * 3600);
  std::uniform_int_distribution<int> broken_roll(0, 999); // 0.3% битых
  std::uniform_int_distribution<int> broken_kind(0, 2);   // вид порчи

  const std::time_t now = std::time(nullptr);
  long long broken = 0;

  for (long long id = 1; id <= rows; ++id) {
    const int p = percent(rng);
    const int type = p < 60 ? 0 : p < 85 ? 1 : p < 95 ? 2 : p < 99 ? 3 : 4;
    const long long uid = user(rng);
    const double amount = type > 1 ? cents(rng) / 100.0 : 0.0;
    const std::string produced_at = iso_utc(now - age(rng));

    if (broken_roll(rng) < 3) {
      ++broken;
      switch (broken_kind(rng)) {
      case 0: // обрезанная строка
        out << id << ',' << uid << ',' << kTypes[type] << '\n';
        break;
      case 1: // сумма не число
        out << id << ',' << uid << ',' << kTypes[type] << ',' << produced_at
            << ",abc\n";
        break;
      default: // время не дата
        out << id << ',' << uid << ',' << kTypes[type] << ",not-a-date,"
            << amount << '\n';
        break;
      }
      continue;
    }

    out << id << ',' << uid << ',' << kTypes[type] << ',' << produced_at << ','
        << amount << '\n';
  }

  std::cout << "rows: " << rows << ", broken: " << broken << '\n';
  return 0;
}