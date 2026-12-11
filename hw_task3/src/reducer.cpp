#include <cstdio>
#include <iostream>
#include <string>

int main() {
  std::string line;
  std::string current;
  long long count = 0;
  double sum = 0.0;

  while (std::getline(std::cin, line)) {
    char type[32] = {0};
    long long c = 0;
    double a = 0.0;

    if (std::sscanf(line.c_str(), "%31[^\t]\t%lld\t%lf", type, &c, &a) != 3) {
      continue;
    }

    if (current.empty()) {
      current = type;
    }

    if (current != type) {
      std::printf("%s\t%lld\t%.2f\n", current.c_str(), count, sum);
      current = type;
      count = 0;
      sum = 0.0;
    }
    count += c;
    sum += a;
  }
  
  if (!current.empty()) {
    std::printf("%s\t%lld\t%.2f\n", current.c_str(), count, sum);
  }
  return 0;
}