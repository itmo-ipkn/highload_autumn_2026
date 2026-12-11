// mapper: CSV со stdin -> "type\t1\tamount"; битые строки уходят в счётчик.
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>

// проверка формата 2026-11-13T22:02:49Z
static bool validTime(const char *t) {
  static const char mask[] = "dddd-dd-ddTdd:dd:ddZ";
  if (std::strlen(t) != 20) {
    return false;
  }
  for (int i = 0; i < 20; i++) {
    if (mask[i] == 'd') {
      if (!std::isdigit(static_cast<unsigned char>(t[i]))) {
        return false;
      }
    } else if (t[i] != mask[i]) {
      return false;
    }
  }
  return true;
}

static void countBroken() {
  std::fprintf(stderr, "reporter:counter:CSV,Broken lines,1\n");
}

int main() {
  std::string line;
  while (std::getline(std::cin, line)) {
    long long id = 0, user = 0;
    char type[16] = {0}, when[32] = {0}, amount[16] = {0};
    int used = 0;

    int got = std::sscanf(line.c_str(), "%lld,%lld,%15[^,],%31[^,],%15s%n", &id,
                          &user, type, when, amount, &used);
    if (got != 5 || used != static_cast<int>(line.size())) {
      countBroken();
      continue;
    }

    char *end = nullptr;
    double value = std::strtod(amount, &end);

    if (end == amount || *end != '\0' || !validTime(when)) {
      countBroken();
      continue;
    }

    std::printf("%s\t1\t%.2f\n", type, value);
  }
  return 0;
}