#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <vector>

struct Case {
    double x, k, center, width, sign;
    bool expiry;
};

double cdf(double x) {
    return std::erfc(-x / std::sqrt(2.0)) / 2;
}

double price(const Case& c) {
    if (c.width == 0) return std::max(0.0, c.sign * (c.x - c.k));
    double d1 = c.center + c.width / 2;
    double d2 = c.center - c.width / 2;
    return std::max(0.0, c.sign * (c.x * cdf(c.sign * d1) - c.k * cdf(c.sign * d2)));
}

extern "C" double prepared_price(double x, double k, double center, double width, double sign) {
    return price({x, k, center, width, sign, false});
}

double run(const std::vector<Case>& cases, int group, std::size_t offset) {
    double sum = 0;
    auto index = offset % cases.size();
    for (int i = 0; i < group; ++i) {
        sum += price(cases[index]);
        if (++index == cases.size()) index = 0;
    }
    return sum;
}

int main(int argc, char** argv) {
    if (argc != 3) return 2;
    std::ifstream file(argv[1]);
    std::vector<Case> cases;
    std::string line;
    while (std::getline(file, line)) {
        std::replace(line.begin(), line.end(), ',', ' ');
        std::istringstream row(line);
        int model, sign;
        double x, k, t, r, q, vol;
        if (!(row >> model >> sign >> x >> k >> t >> r >> q >> vol)) return 2;
        bool forward = model == 76;
        double width = vol * std::sqrt(t);
        cases.push_back({x * std::exp(-(forward ? r : q) * t), k * std::exp(-r * t),
                         width == 0 ? 0 : (std::log1p((x - k) / k) + (forward ? 0 : r - q) * t) / width,
                         width, static_cast<double>(sign), t == 0});
    }
    if (cases.empty()) return 2;
    if (std::string(argv[2]) == "values") {
        for (const auto& c : cases) {
            std::cout << std::setprecision(17) << price(c) << ','
                      << (c.expiry ? "EXPIRY_PAYOFF" : c.width == 0 ? "ZERO_VOLATILITY" : "INTERIOR") << '\n';
        }
        return 0;
    }
    int group = std::stoi(argv[2]);
    volatile double sink = 0;
    for (std::size_t i = 0; i < 12000; ++i) sink = run(cases, group, i);
    std::array<long long, 8000> samples{};
    long long elapsed = 0;
    double sum = 0;
    for (std::size_t i = 0; i < samples.size(); ++i) {
        auto start = std::chrono::steady_clock::now();
        sum += run(cases, group, i);
        samples[i] = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - start).count();
        elapsed += samples[i];
    }
    sink = sum;
    std::sort(samples.begin(), samples.end());
    std::cout << "cpp group=" << group << " prices_per_s=" << std::fixed << std::setprecision(0)
              << samples.size() * group * 1e9 / elapsed << " group_ns=" << samples[3999] << '/' << samples[7599]
              << '/' << samples[7919] << '/' << samples[7991] << " checksum=" << std::setprecision(6) << sink << '\n';
}
